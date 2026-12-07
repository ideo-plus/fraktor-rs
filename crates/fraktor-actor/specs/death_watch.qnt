// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// DeathWatch protocol for stage 4c-1 of #255 (#234): system-message Watch,
// Unwatch, and DeathWatchNotification, per-cell DeathWatch state, closed
// mailbox replies, T1 unwatch on terminate, and T4 parent-first notification.
// #890 adds a watch on a cell of another actor system (#449) and the default
// preRestart, which unwatches each child before it stops it (#400).
//
// Correspondence with Apache Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f)
// and fraktor-actor (stage 4c-1 target):
//
// | Model action / state | Pekko v2.0.0 source                                          | fraktor-actor (4c-1)                                    |
// |----------------------|--------------------------------------------------------------|---------------------------------------------------------|
// | watch(s, t)          | dungeon/DeathWatch.scala:36-66 (watch, watchWith)            | ActorContext::watch / watch_with -> DeathWatch::watch   |
// | unwatch(s, t)        | dungeon/DeathWatch.scala:68-80 (unwatch)                     | ActorContext::unwatch -> DeathWatch::unwatch            |
// | deliverWatch(t)      | dungeon/DeathWatch.scala:183-197 (addWatcher)                | Executor::handle_system(Watch) -> add_watcher           |
// |                      | ActorCell.scala (systemInvoke)                               |                                                         |
// | deliverUnwatch(t)    | dungeon/DeathWatch.scala:199-216 (remWatcher)                | Executor::handle_system(Unwatch) -> rem_watcher         |
// |                      | ActorCell.scala (systemInvoke)                               |                                                         |
// | deliverDWN(s)        | dungeon/DeathWatch.scala:100-124 (watchedActorTerminated)    | Executor::handle_system(DeathWatchNotification)         |
// |                      | dungeon/FaultHandling.scala:274-301 (handleChildTerminated)  | -> watched_actor_terminated, handle_child_terminated    |
// | receiveTerminated(s) | dungeon/DeathWatch.scala:82-95 (receivedTerminated)          | Executor::invoke (Terminated + terminated_queued)       |
// |                      | ActorCell.scala (invoke)                                     |                                                         |
// | beginStop(t)         | dungeon/FaultHandling.scala:180-211 (terminate)              | Executor::handle_terminate -> unwatch_watched_actors    |
// |                      | dungeon/DeathWatch.scala:166-176 (unwatchWatchedActors)      |                                                         |
// | finishStop(t)        | dungeon/FaultHandling.scala:256-272 (finishTerminate)        | Executor::finish_terminate -> tell_watchers_we_died     |
// |                      | dungeon/DeathWatch.scala:134-164 (tellWatchersWeDied)        |                                                         |
// | routeClosed(t)       | ActorRef.scala:643-728 (EmptyLocalActorRef,                  | Executor::route_closed_system_message,                  |
// |                      | DeadLetterActorRef.specialHandle)                            | DeadLettersShared::route_system_undeliverable           |
// | restart(t)           | dungeon/FaultHandling.scala:92-114 (faultRecreate)           | the supervisor's Restart -> Actor::pre_restart          |
// |                      | Actor.scala:627-633 (preRestart: unwatch, then stop, each    | (default: unwatch, then stop, each child)               |
// |                      | child)                                                       |                                                         |
// | injectExternalDWN    | DeathWatchSpec.scala:256-265 (sendSystemMessage(DWN))        | ActorRef::send_death_watch_notification (#1309, #1792)  |
// | watching / watchedBy | dungeon/DeathWatch.scala:28-33 (watching, watchedBy,         | ActorCell.death_watch (DeathWatch: watching,            |
// | / terminatedQueued   | terminatedQueued)                                            | watched_by, terminated_queued)                          |
// | reachability         | DeathWatchSpec.scala:134-142 (notify with one Terminated     | crates/fraktor-actor/tests/death_watch_spec.rs:312-324  |
// | (liveness, #1797)    | when an Actor is stopped)                                    | (owned by ported Spec; Apalache skips temporal checks)  |
//
// Scope and limitations (what this model intentionally omits):
// - Liveness / reachability ("停止したら必ず 1 回 Terminated が届く",
//   Pekko v2.0.0 DeathWatchSpec.scala:134-142): the current Apalache-based
//   `quint verify` (`quint-verify.yml`) cannot check `temporal` properties
//   non-interactively, so reachability is owned by the ported Rust Spec
//   (`crates/fraktor-actor/tests/death_watch_spec.rs:312-324`). The safety
//   properties (DWN emission to all watchers on `finishStop`, `unwatch`
//   cancellation in `deliverDWN` and `receiveTerminated`, and rejection of
//   unwatched external DWN) are enforced by `invariant` (#1789, #1790,
//   #1791, #1792, #1797).
// - Locks, worker threads, and Drop / memory-reclamation ordering.
// - Remote AddressTerminated notifications. A watch across two actor
//   systems of one process is modelled (#449): Pekko sends the Watch to the
//   watchee's own cell (DeathWatch.scala:36-66) whatever system it is in.
// - The suspension of a restarting cell and the re-creation of its instance
//   (FaultHandling.scala:278 finishRecreate). restart(t) is the part of a
//   restart that touches DeathWatch: the default preRestart of t.
// - DeathPactException when Terminated is unhandled (#219).
// - Identify / ActorIdentity (#397) and wildcard ActorSelection (stage 4c-3).
// - System-message replay closing mid-drain (#445).
// - Custom watch_with payload replacement and stash/unstash (covered by
//   bounded_stash.qnt and Rust integration tests).
// - Non-cell FunctionRef / guardian internals (modeled only at the
//   deadLetters / closed-mailbox boundary).
module death_watch {
  type Phase = Open | Stopping | Closed

  type WatchPair = { watcher: str, watchee: str }
  type DwnPayload = {
    actor: str,
    existenceConfirmed: bool,
    addressTerminated: bool,
    notifiesParent: bool,
    uid: int,
  }
  type TerminatedPayload = {
    actor: str,
    existenceConfirmed: bool,
    addressTerminated: bool,
    uid: int,
  }

  type Sys =
    | Watch(WatchPair)
    | Unwatch(WatchPair)
    | DWN(DwnPayload)

  type Msg =
    | Terminated(TerminatedPayload)

  type DeadEvent =
    | Dead(str)
    | Suppressed(str)

  type ClosedWatchOutcome =
    | SentSystemDWN(WatchPair)
    | DroppedWatch(WatchPair)
    | SentNormalDirect(WatchPair)

  type FaultMode =
    | Ok
    | NoClosedWatchAnswer
    | ClosedWatchAsNormal
    | KeepWatchingWhileStopping
    | WatchersBeforeParent
    | DoubleDWN
    | UnwatchPublishes
    | DWNAsDeadLetter
    | IgnoreDWNIfNotWatching
    | SelfWatch
    | ForeignWatchAnsweredAsClosed
    | PreRestartKeepsWatch
    | IgnoreUidOnDWN
    | DropExternalWatchersOnStop
    | DeliverDwnWhenNotWatching
    | ReceiveUnwatchedTerminated

  // Actors:
  //   "p" - parent cell of "c"
  //   "c" - child cell of "p"
  //   "w" - external watcher cell
  //   "x" - initially closed cell
  //   "d" - deadLetters endpoint
  //   "o" - cell of another actor system
  pure val LiveInitCells = Set("p", "c", "w", "o")
  pure val Cells = Set("p", "c", "w", "x", "o")
  pure val Actors = Set("p", "c", "w", "x", "d", "o")
  pure val OtherSystem = Set("o")

  pure def sameSystem(a: str, b: str): bool =
    OtherSystem.contains(a) == OtherSystem.contains(b)

  var phase: str -> Phase
  var watching: str -> Set[str]
  var watchedBy: str -> Set[str]
  var terminatedQueued: str -> Set[str]
  var sys: str -> List[Sys]
  var normal: str -> List[Msg]
  var childHeld: bool
  var parentDwnHandled: bool
  // Each entry is (watcher, watchee, childWasAlreadyFreed).
  var delivered: List[(str, str, bool)]
  var deadLetters: List[DeadEvent]
  var closedWatchLog: List[ClosedWatchOutcome]
  var watchCycles: (str, str) -> int
  var deliveredCount: (str, str) -> int
  var finishDwnLog: List[(str, str)]
  var expectedFinishDwn: Set[(str, str)]
  var faultMode: FaultMode
  // (parent, child): the parent's preRestart stopped the child, and the
  // parent has not watched it again since.
  var restartUnwatched: Set[(str, str)]
  // #1542 (UidClashTest): per-actor UID (incarnation) and the UID each watcher
  // is currently watching / has queued a Terminated for.
  var actorUid: str -> int
  var watchingUid: (str, str) -> int
  var terminatedUid: (str, str) -> int
  var deliveredUids: List[int]
  var staleUidDelivered: bool
  var spuriousTerminatedQueued: bool

  pure def emptySetMap: str -> Set[str] =
    Actors.mapBy(_ => Set())

  pure def emptySysMap: str -> List[Sys] =
    Actors.mapBy(_ => List())

  pure def emptyNormalMap: str -> List[Msg] =
    Actors.mapBy(_ => List())

  pure def zeroPairMap: (str, str) -> int =
    tuples(Actors, Actors).mapBy(_ => 0)

  pure def initPhase: str -> Phase =
    Map("p" -> Open, "c" -> Open, "w" -> Open, "x" -> Closed, "d" -> Closed, "o" -> Open)

  pure def countPair(xs: List[(str, str)], target: (str, str)): int =
    xs.select(x => x == target).length()

  pure def mkPair(w: str, t: str): WatchPair =
    { watcher: w, watchee: t }

  pure def initUidMap: str -> int =
    Actors.mapBy(_ => 1)

  pure def mkDwnWithUid(a: str, ec: bool, at: bool, np: bool, u: int): Sys =
    DWN({ actor: a, existenceConfirmed: ec, addressTerminated: at, notifiesParent: np, uid: u })

  pure def mkDwn(a: str, ec: bool, at: bool, np: bool): Sys =
    mkDwnWithUid(a, ec, at, np, 1)

  pure def mkTerminatedWithUid(a: str, ec: bool, at: bool, u: int): Msg =
    Terminated({ actor: a, existenceConfirmed: ec, addressTerminated: at, uid: u })

  pure def mkTerminated(a: str, ec: bool, at: bool): Msg =
    mkTerminatedWithUid(a, ec, at, 1)

  pure def cancelPair(cycles: (str, str) -> int, s: str, t: str, wSet: Set[str], qSet: Set[str]): (str, str) -> int = {
    val drop = (if (wSet.contains(t)) 1 else 0) + (if (qSet.contains(t)) 1 else 0)
    if (drop > 0) cycles.set((s, t), cycles.get((s, t)) - drop) else cycles
  }

  pure def cancelActor(cycles: (str, str) -> int, s: str, wSet: Set[str], qSet: Set[str]): (str, str) -> int =
    wSet.union(qSet).fold(cycles, (acc, target) => cancelPair(acc, s, target, wSet, qSet))

  action initWith(mode: FaultMode): bool = all {
    phase' = initPhase,
    watching' = emptySetMap,
    watchedBy' = emptySetMap,
    terminatedQueued' = emptySetMap,
    sys' = emptySysMap,
    normal' = emptyNormalMap,
    childHeld' = true,
    parentDwnHandled' = false,
    delivered' = List(),
    deadLetters' = List(),
    closedWatchLog' = List(),
    watchCycles' = zeroPairMap,
    deliveredCount' = zeroPairMap,
    finishDwnLog' = List(),
    expectedFinishDwn' = Set(),
    faultMode' = mode,
    restartUnwatched' = Set(),
    actorUid' = initUidMap,
    watchingUid' = zeroPairMap,
    terminatedUid' = zeroPairMap,
    deliveredUids' = List(),
    staleUidDelivered' = false,
    spuriousTerminatedQueued' = false,
  }

  action init = initWith(Ok)

  action failUnchanged: bool = all {
    false,
    phase' = phase,
    watching' = watching,
    watchedBy' = watchedBy,
    terminatedQueued' = terminatedQueued,
    sys' = sys,
    normal' = normal,
    childHeld' = childHeld,
    parentDwnHandled' = parentDwnHandled,
    delivered' = delivered,
    deadLetters' = deadLetters,
    closedWatchLog' = closedWatchLog,
    watchCycles' = watchCycles,
    deliveredCount' = deliveredCount,
    finishDwnLog' = finishDwnLog,
    expectedFinishDwn' = expectedFinishDwn,
    faultMode' = faultMode,
    restartUnwatched' = restartUnwatched,
    actorUid' = actorUid,
    watchingUid' = watchingUid,
    terminatedUid' = terminatedUid,
    deliveredUids' = deliveredUids,
    staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
  }

  // Action 1: ActorContext::watch / watch_with (DeathWatch.scala:36-66).
  // Optimistically inserts t into watching[s] before sending Watch(s, t),
  // to t's own cell even when t is in another actor system.
  // ForeignWatchAnsweredAsClosed is the executor before #449: a Watch for a
  // cell of another system went to the sender's table of references without
  // a cell, which answered it as from a closed target.
  action watch(s: str, t: str): bool = all {
    s.in(Cells),
    t.in(Actors),
    phase.get(s) == Open,
    if (faultMode == SelfWatch) true else s != t,
    not(watching.get(s).contains(t)),
    watching' = watching.set(s, watching.get(s).union(Set(t))),
    sys' =
      if (faultMode == ForeignWatchAnsweredAsClosed and not(sameSystem(s, t)))
        sys.set(s, sys.get(s).append(mkDwnWithUid(t, false, false, false, actorUid.get(t))))
      else
        sys.set(t, sys.get(t).append(Watch(mkPair(s, t)))),
    watchCycles' = watchCycles.set((s, t), watchCycles.get((s, t)) + 1),
    phase' = phase,
    watchedBy' = watchedBy,
    terminatedQueued' = terminatedQueued,
    normal' = normal,
    childHeld' = childHeld,
    parentDwnHandled' = parentDwnHandled,
    delivered' = delivered,
    deadLetters' = deadLetters,
    closedWatchLog' = closedWatchLog,
    deliveredCount' = deliveredCount,
    finishDwnLog' = finishDwnLog,
    expectedFinishDwn' = expectedFinishDwn,
    faultMode' = faultMode,
    restartUnwatched' = restartUnwatched.exclude(Set((s, t))),
    actorUid' = actorUid,
    watchingUid' = watchingUid.set((s, t), actorUid.get(t)),
    terminatedUid' = terminatedUid,
    deliveredUids' = deliveredUids,
    staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
  }

  // Action 2: ActorContext::unwatch (DeathWatch.scala:68-80).
  // Sends Unwatch only if currently watching; unconditionally removes t from
  // terminatedQueued[s].
  action unwatch(s: str, t: str): bool = all {
    s.in(Cells),
    t.in(Actors),
    phase.get(s) == Open,
    s != t,
    watching.get(s).contains(t) or terminatedQueued.get(s).contains(t),
    val wasWatching = watching.get(s).contains(t)
    all {
      watching' = watching.set(s, watching.get(s).exclude(Set(t))),
      terminatedQueued' = terminatedQueued.set(s, terminatedQueued.get(s).exclude(Set(t))),
      sys' = if (wasWatching) sys.set(t, sys.get(t).append(Unwatch(mkPair(s, t)))) else sys,
      phase' = phase,
      watchedBy' = watchedBy,
      normal' = normal,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      closedWatchLog' = closedWatchLog,
      watchCycles' = cancelPair(watchCycles, s, t, watching.get(s), terminatedQueued.get(s)),
      deliveredCount' = deliveredCount,
      finishDwnLog' = finishDwnLog,
      expectedFinishDwn' = expectedFinishDwn,
      faultMode' = faultMode,
      restartUnwatched' = restartUnwatched,
      actorUid' = actorUid,
      watchingUid' = watchingUid.set((s, t), 0),
      terminatedUid' = terminatedUid,
      deliveredUids' = deliveredUids,
      staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    }
  }

  // Action 3: addWatcher on an open or stopping cell (DeathWatch.scala:183-197).
  action deliverWatch(t: str): bool = all {
    t.in(Cells),
    phase.get(t) != Closed,
    sys.get(t).length() > 0,
    val msg = sys.get(t).head()
    match msg {
      | Watch(p) => all {
          p.watchee == t,
          sys' = sys.set(t, sys.get(t).tail()),
          watchedBy' =
            if (p.watcher != t or faultMode == SelfWatch)
              watchedBy.set(t, watchedBy.get(t).union(Set(p.watcher)))
            else
              watchedBy,
          phase' = phase,
          watching' = watching,
          terminatedQueued' = terminatedQueued,
          normal' = normal,
          childHeld' = childHeld,
          parentDwnHandled' = parentDwnHandled,
          delivered' = delivered,
          deadLetters' = deadLetters,
          closedWatchLog' = closedWatchLog,
          watchCycles' = watchCycles,
          deliveredCount' = deliveredCount,
          finishDwnLog' = finishDwnLog,
          expectedFinishDwn' = expectedFinishDwn,
          faultMode' = faultMode,
          restartUnwatched' = restartUnwatched,
          actorUid' = actorUid,
          watchingUid' = watchingUid,
          terminatedUid' = terminatedUid,
          deliveredUids' = deliveredUids,
          staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
        }
      | _ => failUnchanged
    }
  }

  // Action 4: remWatcher on an open or stopping cell (DeathWatch.scala:199-216).
  action deliverUnwatch(t: str): bool = all {
    t.in(Cells),
    phase.get(t) != Closed,
    sys.get(t).length() > 0,
    val msg = sys.get(t).head()
    match msg {
      | Unwatch(p) => all {
          p.watchee == t,
          sys' = sys.set(t, sys.get(t).tail()),
          watchedBy' = watchedBy.set(t, watchedBy.get(t).exclude(Set(p.watcher))),
          phase' = phase,
          watching' = watching,
          terminatedQueued' = terminatedQueued,
          normal' = normal,
          childHeld' = childHeld,
          parentDwnHandled' = parentDwnHandled,
          delivered' = delivered,
          deadLetters' = deadLetters,
          closedWatchLog' = closedWatchLog,
          watchCycles' = watchCycles,
          deliveredCount' = deliveredCount,
          finishDwnLog' = finishDwnLog,
          expectedFinishDwn' = expectedFinishDwn,
          faultMode' = faultMode,
          restartUnwatched' = restartUnwatched,
          actorUid' = actorUid,
          watchingUid' = watchingUid,
          terminatedUid' = terminatedUid,
          deliveredUids' = deliveredUids,
          staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
        }
      | _ => failUnchanged
    }
  }

  // Action 5: watchedActorTerminated + handleChildTerminated
  // (DeathWatch.scala:100-124, FaultHandling.scala:274-301).
  action deliverDWN(s: str): bool = all {
    s.in(Cells),
    phase.get(s) != Closed,
    sys.get(s).length() > 0,
    val msg = sys.get(s).head()
    match msg {
      | DWN(d) =>
        val uidMatches = (faultMode == IgnoreUidOnDWN) or (watchingUid.get((s, d.actor)) == d.uid)
        val isWatching = watching.get(s).contains(d.actor) and uidMatches
        val enqueueTerminated = (isWatching or faultMode == DeliverDwnWhenNotWatching) and phase.get(s) == Open
        val absorbedWatch = isWatching and (phase.get(s) != Open or terminatedQueued.get(s).contains(d.actor))
        val spuriousEnqueue = enqueueTerminated and not(watching.get(s).contains(d.actor))
        val staleMatch = watching.get(s).contains(d.actor) and (watchingUid.get((s, d.actor)) != d.uid) and (faultMode == IgnoreUidOnDWN)
        val isParentCleanup = s == "p" and d.actor == "c" and d.notifiesParent and d.uid == actorUid.get("c")
        val skipParentCleanup = faultMode == IgnoreDWNIfNotWatching and not(isWatching)
        all {
          sys' = sys.set(s, sys.get(s).tail()),
          watching' =
            if (isWatching) watching.set(s, watching.get(s).exclude(Set(d.actor)))
            else watching,
          normal' =
            if (enqueueTerminated)
              normal.set(s, normal.get(s).append(mkTerminatedWithUid(d.actor, d.existenceConfirmed, d.addressTerminated, d.uid)))
            else
              normal,
          terminatedQueued' =
            if (enqueueTerminated)
              terminatedQueued.set(s, terminatedQueued.get(s).union(Set(d.actor)))
            else
              terminatedQueued,
          childHeld' =
            if (isParentCleanup and not(skipParentCleanup)) false
            else childHeld,
          parentDwnHandled' =
            if (isParentCleanup) true
            else parentDwnHandled,
          phase' = phase,
          watchedBy' = watchedBy,
          delivered' = delivered,
          deadLetters' = deadLetters,
          closedWatchLog' = closedWatchLog,
          watchCycles' =
            if (absorbedWatch) watchCycles.set((s, d.actor), watchCycles.get((s, d.actor)) - 1)
            else watchCycles,
          deliveredCount' = deliveredCount,
          finishDwnLog' = finishDwnLog,
          expectedFinishDwn' = expectedFinishDwn,
          faultMode' = faultMode,
          restartUnwatched' = restartUnwatched,
          actorUid' = actorUid,
          watchingUid' =
            if (isWatching) watchingUid.set((s, d.actor), 0)
            else watchingUid,
          terminatedUid' =
            if (enqueueTerminated) terminatedUid.set((s, d.actor), d.uid)
            else terminatedUid,
          deliveredUids' = deliveredUids,
          staleUidDelivered' = (staleUidDelivered or staleMatch),
          spuriousTerminatedQueued' = (spuriousTerminatedQueued or spuriousEnqueue),
        }
      | _ => failUnchanged
    }
  }

  // Action 6: receivedTerminated in ActorCell.invoke (DeathWatch.scala:82-95).
  // Delivers Terminated only when watchee is still in terminatedQueued[s];
  // otherwise drops the cancelled notice.
  action receiveTerminated(s: str): bool = all {
    s.in(Cells),
    phase.get(s) == Open,
    normal.get(s).length() > 0,
    val msg = normal.get(s).head()
    match msg {
      | Terminated(term) =>
        val a = term.actor
        val queued = terminatedQueued.get(s).contains(a) or faultMode == ReceiveUnwatchedTerminated
        all {
          normal' = normal.set(s, normal.get(s).tail()),
          terminatedQueued' =
            if (queued) terminatedQueued.set(s, terminatedQueued.get(s).exclude(Set(a)))
            else terminatedQueued,
          delivered' =
            if (queued) delivered.append((s, a, not(childHeld) or term.uid < actorUid.get(a)))
            else delivered,
          deliveredCount' =
            if (queued) deliveredCount.set((s, a), deliveredCount.get((s, a)) + 1)
            else deliveredCount,
          phase' = phase,
          watching' = watching,
          watchedBy' = watchedBy,
          sys' = sys,
          childHeld' = childHeld,
          parentDwnHandled' = parentDwnHandled,
          deadLetters' = deadLetters,
          closedWatchLog' = closedWatchLog,
          watchCycles' = watchCycles,
          finishDwnLog' = finishDwnLog,
          expectedFinishDwn' = expectedFinishDwn,
          faultMode' = faultMode,
          restartUnwatched' = restartUnwatched,
          actorUid' = actorUid,
          watchingUid' = watchingUid,
          terminatedUid' = terminatedUid,
          deliveredUids' =
            if (queued) deliveredUids.append(term.uid)
            else deliveredUids,
          staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
        }
    }
  }

  // Action 7: T1 terminate + unwatchWatchedActors
  // (FaultHandling.scala:180-211, DeathWatch.scala:166-176).
  action beginStop(t: str): bool = all {
    t.in(LiveInitCells),
    phase.get(t) == Open,
    val targets = watching.get(t)
    val keep = faultMode == KeepWatchingWhileStopping
    all {
      phase' = phase.set(t, Stopping),
      watching' = if (keep) watching else watching.set(t, Set()),
      terminatedQueued' = if (keep) terminatedQueued else terminatedQueued.set(t, Set()),
      sys' =
        if (keep) sys
        else targets.fold(sys, (acc, target) => acc.set(target, acc.get(target).append(Unwatch(mkPair(t, target))))),
      watchedBy' = watchedBy,
      normal' = normal,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      closedWatchLog' = closedWatchLog,
      watchCycles' =
        if (keep) watchCycles
        else cancelActor(watchCycles, t, watching.get(t), terminatedQueued.get(t)),
      deliveredCount' = deliveredCount,
      finishDwnLog' = finishDwnLog,
      expectedFinishDwn' = expectedFinishDwn,
      faultMode' = faultMode,
      restartUnwatched' = restartUnwatched,
      actorUid' = actorUid,
      watchingUid' = watchingUid,
      terminatedUid' = terminatedUid,
      deliveredUids' = deliveredUids,
      staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    }
  }

  // Action 8: T3 close mailbox + T4 parent-first DWN + tellWatchersWeDied
  // (FaultHandling.scala:256-272, DeathWatch.scala:134-164).
  action finishStop(t: str): bool = all {
    t.in(LiveInitCells),
    phase.get(t) == Stopping,
    // Parent waits for its child to finish terminating before closing.
    (t == "p") implies not(childHeld),
    val watchers = watchedBy.get(t)
    val isChild = t == "c"
    val u = actorUid.get(t)
    val nonParentWatchers = if (isChild) watchers.exclude(Set("p")) else watchers
    val sysAfter =
      if (isChild and faultMode == WatchersBeforeParent) {
        // Fault: notify watchers (including parent as watcher) BEFORE parent DWN.
        val sysWithWatchers = watchers.fold(sys, (acc, w) =>
          acc.set(w, acc.get(w).append(mkDwnWithUid(t, true, false, false, u))))
        sysWithWatchers.set("p", sysWithWatchers.get("p").append(mkDwnWithUid(t, true, false, true, u)))
      } else if (isChild and faultMode == DoubleDWN) {
        // Fault: notify parent as parent AND also do not skip parent in watchedBy.
        val sysWithParent = sys.set("p", sys.get("p").append(mkDwnWithUid(t, true, false, true, u)))
        watchers.fold(sysWithParent, (acc, w) =>
          acc.set(w, acc.get(w).append(mkDwnWithUid(t, true, false, false, u))))
      } else if (faultMode == DropExternalWatchersOnStop) {
        // Fault (#1789 / #1166): omit DWN to external watchers.
        if (isChild) sys.set("p", sys.get("p").append(mkDwnWithUid(t, true, false, true, u)))
        else sys
      } else if (isChild) {
        // Correct T4: one parent DWN (notifiesParent=true), then remaining watchers.
        val sysWithParent = sys.set("p", sys.get("p").append(mkDwnWithUid(t, true, false, true, u)))
        nonParentWatchers.fold(sysWithParent, (acc, w) =>
          acc.set(w, acc.get(w).append(mkDwnWithUid(t, true, false, false, u))))
      } else {
        watchers.fold(sys, (acc, w) =>
          acc.set(w, acc.get(w).append(mkDwnWithUid(t, true, false, false, u))))
      }
    val logAfter =
      if (isChild and (faultMode == WatchersBeforeParent or faultMode == DoubleDWN)) {
        val withParent = finishDwnLog.append(("p", t))
        watchers.fold(withParent, (acc, w) => acc.append((w, t)))
      } else if (faultMode == DropExternalWatchersOnStop) {
        if (isChild) finishDwnLog.append(("p", t))
        else finishDwnLog
      } else if (isChild) {
        val withParent = finishDwnLog.append(("p", t))
        nonParentWatchers.fold(withParent, (acc, w) => acc.append((w, t)))
      } else {
        watchers.fold(finishDwnLog, (acc, w) => acc.append((w, t)))
      }
    val requiredDwn =
      if (isChild) watchers.map(w => (w, t)).union(Set(("p", t)))
      else watchers.map(w => (w, t))
    all {
      phase' = phase.set(t, Closed),
      watchedBy' = watchedBy.set(t, Set()),
      sys' = sysAfter,
      finishDwnLog' = logAfter,
      expectedFinishDwn' = expectedFinishDwn.union(requiredDwn),
      watching' = watching,
      terminatedQueued' = terminatedQueued,
      normal' = normal,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      closedWatchLog' = closedWatchLog,
      watchCycles' = watchCycles,
      deliveredCount' = deliveredCount,
      faultMode' = faultMode,
      restartUnwatched' = restartUnwatched,
      actorUid' = actorUid,
      watchingUid' = watchingUid,
      terminatedUid' = terminatedUid,
      deliveredUids' = deliveredUids,
      staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    }
  }

  // Action 9: Closed-mailbox and deadLetters system-message routing
  // (ActorRef.scala:643-728, Executor::route_closed_system_message).
  action routeClosed(t: str): bool = all {
    t.in(Actors),
    phase.get(t) == Closed,
    sys.get(t).length() > 0,
    val msg = sys.get(t).head()
    val sysPopped = sys.set(t, sys.get(t).tail())
    match msg {
      | Watch(p) =>
        val shouldAnswer = p.watchee != "d" and p.watcher != "d"
        val u = actorUid.get(p.watchee)
        all {
          sys' =
            if (shouldAnswer and faultMode != NoClosedWatchAnswer and faultMode != ClosedWatchAsNormal)
              sysPopped.set(p.watcher, sysPopped.get(p.watcher).append(mkDwnWithUid(p.watchee, false, false, false, u)))
            else
              sysPopped,
          normal' =
            if (shouldAnswer and faultMode == ClosedWatchAsNormal)
              normal.set(p.watcher, normal.get(p.watcher).append(mkTerminatedWithUid(p.watchee, false, false, u)))
            else
              normal,
          closedWatchLog' =
            if (not(shouldAnswer)) closedWatchLog
            else if (faultMode == NoClosedWatchAnswer) closedWatchLog.append(DroppedWatch(p))
            else if (faultMode == ClosedWatchAsNormal) closedWatchLog.append(SentNormalDirect(p))
            else closedWatchLog.append(SentSystemDWN(p)),
          deadLetters' = deadLetters,
          phase' = phase,
          watching' = watching,
          watchedBy' = watchedBy,
          terminatedQueued' = terminatedQueued,
          childHeld' = childHeld,
          parentDwnHandled' = parentDwnHandled,
          delivered' = delivered,
          watchCycles' = watchCycles,
          deliveredCount' = deliveredCount,
          finishDwnLog' = finishDwnLog,
          expectedFinishDwn' = expectedFinishDwn,
          faultMode' = faultMode,
          restartUnwatched' = restartUnwatched,
          actorUid' = actorUid,
          watchingUid' = watchingUid,
          terminatedUid' = terminatedUid,
          deliveredUids' = deliveredUids,
          staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
        }
      | Unwatch(_) => all {
          sys' = sysPopped,
          deadLetters' =
            if (faultMode == UnwatchPublishes) deadLetters.append(Dead("Unwatch"))
            else deadLetters,
          phase' = phase,
          watching' = watching,
          watchedBy' = watchedBy,
          terminatedQueued' = terminatedQueued,
          normal' = normal,
          childHeld' = childHeld,
          parentDwnHandled' = parentDwnHandled,
          delivered' = delivered,
          closedWatchLog' = closedWatchLog,
          watchCycles' = watchCycles,
          deliveredCount' = deliveredCount,
          finishDwnLog' = finishDwnLog,
          expectedFinishDwn' = expectedFinishDwn,
          faultMode' = faultMode,
          restartUnwatched' = restartUnwatched,
          actorUid' = actorUid,
          watchingUid' = watchingUid,
          terminatedUid' = terminatedUid,
          deliveredUids' = deliveredUids,
          staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
        }
      | DWN(_) => all {
          sys' = sysPopped,
          deadLetters' =
            if (faultMode == DWNAsDeadLetter) deadLetters.append(Dead("DWN"))
            else deadLetters.append(Suppressed("DWN")),
          phase' = phase,
          watching' = watching,
          watchedBy' = watchedBy,
          terminatedQueued' = terminatedQueued,
          normal' = normal,
          childHeld' = childHeld,
          parentDwnHandled' = parentDwnHandled,
          delivered' = delivered,
          closedWatchLog' = closedWatchLog,
          watchCycles' = watchCycles,
          deliveredCount' = deliveredCount,
          finishDwnLog' = finishDwnLog,
          expectedFinishDwn' = expectedFinishDwn,
          faultMode' = faultMode,
          restartUnwatched' = restartUnwatched,
          actorUid' = actorUid,
          watchingUid' = watchingUid,
          terminatedUid' = terminatedUid,
          deliveredUids' = deliveredUids,
          staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
        }
    }
  }

  // Action 10: a restart of the parent "p" by its supervisor
  // (FaultHandling.scala:92-114 faultRecreate) runs the default preRestart
  // (Actor.scala:627-633): for each child, context.unwatch(child), then
  // context.stop(child). The child's stop is beginStop of the child.
  // PreRestartKeepsWatch is the default pre_restart before #400: it stops the
  // child without unwatching it, so the restarted instance gets the child's
  // Terminated.
  action restart(t: str): bool = all {
    t == "p",
    phase.get(t) == Open,
    childHeld,
    phase.get("c") == Open,
    val unwatches = faultMode != PreRestartKeepsWatch
    val wasWatching = unwatches and watching.get(t).contains("c")
    val childTargets = watching.get("c")
    val sysUnwatched =
      if (wasWatching) sys.set("c", sys.get("c").append(Unwatch(mkPair(t, "c")))) else sys
    val watchingUnwatched =
      if (unwatches) watching.set(t, watching.get(t).exclude(Set("c"))) else watching
    val queuedUnwatched =
      if (unwatches) terminatedQueued.set(t, terminatedQueued.get(t).exclude(Set("c"))) else terminatedQueued
    val cyclesAfterParent =
      if (unwatches) cancelPair(watchCycles, t, "c", watching.get(t), terminatedQueued.get(t))
      else watchCycles
    val cyclesAfterChild =
      cancelActor(cyclesAfterParent, "c", watching.get("c"), terminatedQueued.get("c"))
    all {
      phase' = phase.set("c", Stopping),
      watching' = watchingUnwatched.set("c", Set()),
      terminatedQueued' = queuedUnwatched.set("c", Set()),
      sys' = childTargets.fold(sysUnwatched, (acc, target) =>
        acc.set(target, acc.get(target).append(Unwatch(mkPair("c", target))))),
      restartUnwatched' = restartUnwatched.union(Set((t, "c"))),
      watchedBy' = watchedBy,
      normal' = normal,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      closedWatchLog' = closedWatchLog,
      watchCycles' = cyclesAfterChild,
      deliveredCount' = deliveredCount,
      finishDwnLog' = finishDwnLog,
      expectedFinishDwn' = expectedFinishDwn,
      faultMode' = faultMode,
      actorUid' = actorUid,
      watchingUid' = if (unwatches) watchingUid.set((t, "c"), 0) else watchingUid,
      terminatedUid' = terminatedUid,
      deliveredUids' = deliveredUids,
      staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    }
  }

  // Action 11: #1542 (UidClashTest.scala:67-80): after old child "c" has
  // terminated and freed its name in "p", "p" recreates a new child with the
  // same name "c" and a new UID (incarnation 2).
  action recreateChild: bool = all {
    phase.get("p") == Open,
    phase.get("c") == Closed,
    not(childHeld),
    actorUid.get("c") < 2,
    // The old cell's mailbox does not carry over to the new child: the
    // executor closes it (`queued_to_dead_letters`) before the parent learns of
    // the end. Its system messages are routed as a closed cell's
    // (`routeClosed`) first; its normal messages (Terminated notices it never
    // received) are discarded below. `deadLetters` records system messages
    // only, so the discarded ones are not counted there.
    sys.get("c") == List(),
    // No watcher still holds the old child's Terminated: terminatedQueued is
    // keyed by name, so a pending one would match the new child's. Keying it
    // by (actor, uid) to lift this is #1735.
    Cells.forall(s => not(terminatedQueued.get(s).contains("c"))),
    phase' = phase.set("c", Open),
    actorUid' = actorUid.set("c", actorUid.get("c") + 1),
    childHeld' = true,
    parentDwnHandled' = false,
    watchedBy' = watchedBy.set("c", Set()),
    restartUnwatched' = restartUnwatched.exclude(Set(("p", "c"))),
    finishDwnLog' = finishDwnLog.select(e => e._2 != "c"),
    expectedFinishDwn' = expectedFinishDwn.filter(e => e._2 != "c"),
    watching' = watching,
    terminatedQueued' = terminatedQueued,
    sys' = sys,
    normal' = normal.set("c", List()),
    delivered' = delivered,
    deadLetters' = deadLetters,
    closedWatchLog' = closedWatchLog,
    watchCycles' = watchCycles,
    deliveredCount' = deliveredCount,
    faultMode' = faultMode,
    watchingUid' = watchingUid,
    terminatedUid' = terminatedUid,
    deliveredUids' = deliveredUids,
    staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
  }

  // Action 12: Direct external DeathWatchNotification injection to an
  // unwatched live actor (DeathWatchSpec.scala:256-265, #1309, #1792).
  // Uses notifiesParent = false so it never interferes with parentDwnHandled.
  action injectExternalDWN(s: str, t: str): bool = all {
    s.in(Cells),
    t.in(Cells),
    s != t,
    phase.get(s) == Open,
    phase.get(t) == Closed,
    not(watching.get(s).contains(t)),
    sys' = sys.set(s, sys.get(s).append(mkDwnWithUid(t, true, false, false, actorUid.get(t)))),
    phase' = phase,
    watching' = watching,
    watchedBy' = watchedBy,
    terminatedQueued' = terminatedQueued,
    normal' = normal,
    childHeld' = childHeld,
    parentDwnHandled' = parentDwnHandled,
    delivered' = delivered,
    deadLetters' = deadLetters,
    closedWatchLog' = closedWatchLog,
    watchCycles' = watchCycles,
    deliveredCount' = deliveredCount,
    finishDwnLog' = finishDwnLog,
    expectedFinishDwn' = expectedFinishDwn,
    faultMode' = faultMode,
    restartUnwatched' = restartUnwatched,
    actorUid' = actorUid,
    watchingUid' = watchingUid,
    terminatedUid' = terminatedUid,
    deliveredUids' = deliveredUids,
    staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
  }
  action step = any {
    nondet s = oneOf(Cells)
    nondet t = oneOf(Actors)
    watch(s, t),
    nondet s = oneOf(Cells)
    nondet t = oneOf(Actors)
    unwatch(s, t),
    nondet t = oneOf(Cells)
    deliverWatch(t),
    nondet t = oneOf(Cells)
    deliverUnwatch(t),
    nondet s = oneOf(Cells)
    deliverDWN(s),
    nondet s = oneOf(Cells)
    receiveTerminated(s),
    nondet t = oneOf(LiveInitCells)
    beginStop(t),
    nondet t = oneOf(LiveInitCells)
    finishStop(t),
    nondet t = oneOf(Actors)
    routeClosed(t),
    restart("p"),
    recreateChild,
    nondet s = oneOf(Cells)
    nondet t = oneOf(Cells)
    injectExternalDWN(s, t),
  }

  // --- 12 Invariants ---

  // 1. No actor ever includes itself in watching or watchedBy.
  val noSelfWatch = Actors.forall(a =>
    not(watching.get(a).contains(a)) and not(watchedBy.get(a).contains(a))
  )

  // 2. Watch to a closed mailbox (watchee != d && watcher != d) answers with
  //    system DWN(watchee, false, false), never drops, never bypasses to normal
  //    queue, and never becomes a DeadLetter.
  val closedWatchAnswered = and {
    closedWatchLog.indices().forall(i =>
      match closedWatchLog[i] {
        | SentSystemDWN(_) => true
        | DroppedWatch(_) => false
        | SentNormalDirect(_) => false
      }
    ),
    deadLetters.indices().forall(i => deadLetters[i] != Dead("Watch")),
  }

  // 3. Unwatch to a closed mailbox produces neither DeadLetter nor SuppressedDeadLetter.
  val closedUnwatchSilent = deadLetters.indices().forall(i =>
    deadLetters[i] != Dead("Unwatch") and deadLetters[i] != Suppressed("Unwatch")
  )

  // 4. DWN to a closed watcher produces only SuppressedDeadLetter, never DeadLetter.
  val dwnSuppressed = deadLetters.indices().forall(i =>
    deadLetters[i] != Dead("DWN")
  )

  // 5. Terminated is only queued or delivered for pairs with an active
  //    (non-cancelled) watch cycle, and delivered + watching + queued count
  //    never exceeds effective watch cycles (unwatch/stop/restart cancel
  //    pending cycles; #1790, #1791, #1792).
  val noTerminatedWithoutWatch = and {
    not(spuriousTerminatedQueued),
    Actors.forall(s => terminatedQueued.get(s).forall(t =>
      watchCycles.get((s, t)) > 0
    )),
    delivered.indices().forall(i =>
      val entry = delivered[i]
      watchCycles.get((entry._1, entry._2)) > 0
    ),
    Actors.forall(s => Actors.forall(t => {
      val inWatching = if (watching.get(s).contains(t)) 1 else 0
      val inQueued = if (terminatedQueued.get(s).contains(t)) 1 else 0
      deliveredCount.get((s, t)) + inWatching + inQueued <= watchCycles.get((s, t))
    })),
  }

  // 6. At most one termination notice per watch cycle and at most one
  //    finishStop DWN per (recipient, stoppedActor).
  val noDuplicateNotice = and {
    Actors.forall(s => Actors.forall(t =>
      deliveredCount.get((s, t)) <= watchCycles.get((s, t))
    )),
    finishDwnLog.indices().forall(i =>
      countPair(finishDwnLog, finishDwnLog[i]) == 1
    ),
  }

  // 7. When parent "p" receives Terminated for child "c", childHeld is already
  //    false (handleChildTerminated finished); and once "p" handles "c"'s
  //    parent DWN, childHeld must be false even if "p" was not watching "c".
  val parentBeforeWatchers = and {
    delivered.indices().forall(i =>
      val entry = delivered[i]
      (entry._1 == "p" and entry._2 == "c") implies entry._3
    ),
    parentDwnHandled implies not(childHeld),
  }

  // 8. A stopping or closed actor keeps neither watching nor terminatedQueued entries.
  val stoppingWatcherUnwatches = Cells.forall(s =>
    (phase.get(s) != Open) implies (
      watching.get(s) == Set() and terminatedQueued.get(s) == Set()
    )
  )

  // 9. A Terminated is queued or delivered only for an actor that has
  //    stopped (or an older incarnation whose UID is strictly less than the
  //    current incarnation): a watch of a live cell of another system is not
  //    answered as from a closed target.
  val noticeOnlyAfterStop = and {
    Cells.forall(s => terminatedQueued.get(s).forall(a =>
      phase.get(a) == Closed or terminatedUid.get((s, a)) < actorUid.get(a)
    )),
    delivered.indices().forall(i =>
      phase.get(delivered[i]._2) == Closed or deliveredUids[i] < actorUid.get(delivered[i]._2)
    ),
  }

  // 10. After its preRestart, a parent neither watches the children it
  //     stopped nor has their Terminated queued, until it watches them again.
  val preRestartUnwatches = restartUnwatched.forall(pair =>
    not(watching.get(pair._1).contains(pair._2)) and not(terminatedQueued.get(pair._1).contains(pair._2))
  )

  // 11. #1542 (UidClashTest): a stale DWN carrying an older UID never matches
  //     a watch registered for a newer incarnation of the same path name.
  val noStaleUidTerminated = not(staleUidDelivered)

  // 12. Every watcher registered in watchedBy[t] at finishStop(t) (plus parent
  //     "p" for child "c") receives a finishStop DWN (DeathWatchSpec.scala:153-166,
  //     DeathWatch.scala:134-164, #1789 / #1166).
  val allWatchersNotifiedOnStop =
    expectedFinishDwn.forall(pair => countPair(finishDwnLog, pair) == 1)
  val invariant = and {
    noSelfWatch,
    closedWatchAnswered,
    closedUnwatchSilent,
    dwnSuppressed,
    noTerminatedWithoutWatch,
    noDuplicateNotice,
    parentBeforeWatchers,
    stoppingWatcherUnwatches,
    noticeOnlyAfterStop,
    preRestartUnwatches,
    noStaleUidTerminated,
    allWatchersNotifiedOnStop,
  }

  // --- Condition (b): Positive Witnesses ---

  // Witness 1: Watching an already-closed mailbox ("x") goes through
  // routeClosed -> DWN(false, false) -> deliverDWN -> receiveTerminated.
  run closedWatchWitnessTest =
    init
      .then(watch("w", "x"))
      .expect(invariant and watching.get("w").contains("x"))
      .then(routeClosed("x"))
      .expect(invariant and closedWatchLog == List(SentSystemDWN(mkPair("w", "x"))))
      .then(deliverDWN("w"))
      .expect(invariant and not(watching.get("w").contains("x")) and terminatedQueued.get("w").contains("x"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "x", false)),
        deliveredCount.get(("w", "x")) == 1,
        deadLetters == List(),
      })

  // Witness 2: T4 parent-as-watcher + external watcher scenario.
  // Parent receives Terminated("c") with childHeld == false, no duplicate DWN.
  run parentT4WitnessTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .expect(invariant and countPair(finishDwnLog, ("p", "c")) == 1 and countPair(finishDwnLog, ("w", "c")) == 1)
      .then(deliverDWN("p"))
      .expect(invariant and not(childHeld) and terminatedQueued.get("p").contains("c"))
      .then(receiveTerminated("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        not(childHeld),
        delivered == List(("p", "c", true), ("w", "c", true)),
        deadLetters == List(),
      })

  // Witness 3: Parent NOT watching child still clears childHeld on parent DWN.
  run parentNotWatchingWitnessTest =
    init
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .expect(and {
        invariant,
        parentDwnHandled,
        not(childHeld),
        normal.get("p") == List(),
      })

  // Witness 5: "w" watches "o", a cell of another actor system, and gets
  // its Terminated only after "o" has stopped (#449).
  run crossSystemWatchWitnessTest =
    init
      .then(watch("w", "o"))
      .then(deliverWatch("o"))
      .expect(invariant and watchedBy.get("o") == Set("w") and delivered == List())
      .then(beginStop("o"))
      .then(finishStop("o"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "o", false)),
        watching.get("w") == Set(),
        deadLetters == List(),
      })

  // Witness 6: "p" watches its child "c" and restarts. Its preRestart
  // unwatches "c" before it stops it, so the restarted "p" gets no
  // Terminated for "c" (#400).
  run preRestartWitnessTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(restart("p"))
      .expect(invariant and not(watching.get("p").contains("c")) and sys.get("c") == List(Unwatch(mkPair("p", "c"))))
      .then(deliverUnwatch("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .expect(and {
        invariant,
        not(childHeld),
        phase.get("c") == Closed,
        normal.get("p") == List(),
        delivered == List(),
      })

  // Witness 4: Exercises all actions in Ok mode, including:
  // - watch/unwatch/deliverWatch/deliverUnwatch on a live actor
  // - unwatch cancelling a queued Terminated before receiveTerminated
  // - watch on deadLetters ("d") producing no DWN and no dead letters
  // - DWN arriving at a closed watcher suppressed as Suppressed("DWN")
  run allActionsWitnessTest =
    init
      // Live watch + unwatch + deliverWatch + deliverUnwatch
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(unwatch("w", "c"))
      .then(deliverUnwatch("c"))
      .expect(invariant and watchedBy.get("c") == Set())
      // Watching deadLetters ("d") is silent and yields no DWN
      .then(watch("w", "d"))
      .then(routeClosed("d"))
      .expect(invariant and sys.get("w") == List() and deadLetters == List())
      .then(unwatch("w", "d"))
      .then(routeClosed("d"))
      .expect(invariant and deadLetters == List())
      // Unwatch cancels an already-queued Terminated
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(unwatch("w", "x"))
      .then(receiveTerminated("w"))
      .expect(invariant and delivered == List())
      // Stop "c" while "p" watches it, and "w" stops with a DWN in flight
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      // "w" begins and finishes stopping before draining DWN("c")
      .then(beginStop("w"))
      .then(finishStop("w"))
      .then(routeClosed("w"))
      .expect(invariant and deadLetters == List(Suppressed("DWN")))
      // "p" drains DWN("c"), frees child, receives Terminated("c"), then stops
      .then(deliverDWN("p"))
      .then(receiveTerminated("p"))
      .then(beginStop("p"))
      .then(finishStop("p"))
      .expect(and {
        invariant,
        phase.get("p") == Closed,
        phase.get("c") == Closed,
        phase.get("w") == Closed,
        delivered == List(("p", "c", true)),
        deadLetters == List(Suppressed("DWN")),
      })

  // --- Condition (a): 11 Negative-Control Fault Modes ---

  // 1. NoClosedWatchAnswer: closed mailbox drops Watch without sending DWN.
  run noClosedWatchAnswerTest =
    initWith(NoClosedWatchAnswer)
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .expect(not(closedWatchAnswered) and not(invariant))

  // 2. ClosedWatchAsNormal: closed mailbox pushes Terminated directly to normal queue.
  run closedWatchAsNormalTest =
    initWith(ClosedWatchAsNormal)
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .expect(not(closedWatchAnswered) and not(invariant))

  // 3. KeepWatchingWhileStopping: beginStop fails to clear watching/terminatedQueued.
  run keepWatchingWhileStoppingTest =
    initWith(KeepWatchingWhileStopping)
      .then(watch("w", "c"))
      .then(beginStop("w"))
      .expect(not(stoppingWatcherUnwatches) and not(invariant))

  // 4. WatchersBeforeParent: parent receives watcher Terminated while childHeld is true.
  run watchersBeforeParentTest =
    initWith(WatchersBeforeParent)
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(receiveTerminated("p"))
      .expect(not(parentBeforeWatchers) and not(invariant))

  // 5. DoubleDWN: finishStop sends DWN to parent twice (as parent and as watcher).
  run doubleDwnTest =
    initWith(DoubleDWN)
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .expect(not(noDuplicateNotice) and not(invariant))

  // 6. UnwatchPublishes: closed mailbox publishes DeadLetter for Unwatch.
  run unwatchPublishesTest =
    initWith(UnwatchPublishes)
      .then(watch("w", "x"))
      .then(unwatch("w", "x"))
      .then(routeClosed("x"))
      .then(routeClosed("x"))
      .expect(not(closedUnwatchSilent) and not(invariant))

  // 7. DWNAsDeadLetter: closed watcher publishes DWN as DeadLetter instead of SuppressedDeadLetter.
  run dwnAsDeadLetterTest =
    initWith(DWNAsDeadLetter)
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(beginStop("w"))
      .then(finishStop("w"))
      .then(routeClosed("w"))
      .expect(not(dwnSuppressed) and not(invariant))

  // 8. IgnoreDWNIfNotWatching: parent skips handleChildTerminated when not watching child.
  run ignoreDwnIfNotWatchingTest =
    initWith(IgnoreDWNIfNotWatching)
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .expect(not(parentBeforeWatchers) and not(invariant))

  // 9. SelfWatch: actor registers itself in watching/watchedBy.
  run selfWatchTest =
    initWith(SelfWatch)
      .then(watch("w", "w"))
      .expect(not(noSelfWatch) and not(invariant))

  // 10. ForeignWatchAnsweredAsClosed: before #449, a Watch for a cell of
  //     another system is answered as from a closed target, and "w" gets the
  //     Terminated of "o" while "o" is alive.
  run foreignWatchAnsweredAsClosedTest =
    initWith(ForeignWatchAnsweredAsClosed)
      .then(watch("w", "o"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        not(noticeOnlyAfterStop),
        not(invariant),
        phase.get("o") == Open,
        delivered == List(("w", "o", false)),
      })

  // 11. PreRestartKeepsWatch: before #400, preRestart stops "c" while "p"
  //     still watches it, and the restarted "p" gets the Terminated of "c".
  run preRestartKeepsWatchTest =
    initWith(PreRestartKeepsWatch)
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(restart("p"))
      .expect(not(preRestartUnwatches) and not(invariant))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(receiveTerminated("p"))
      .expect(and {
        not(childHeld),
        delivered == List(("p", "c", true)),
      })
  // Witness 7 (#1542, UidClashTest.scala:67-80): "p" watches child "c" (UID 1)
  // and "w" also watches "c" (UID 1). "p" restarts (preRestart unwatches and
  // stops old "c"), old "c" finishes stopping, "p" handles parent DWN and
  // recreates "c" with the same name and UID 2, and both "p" and "w" watch the
  // new "c" (UID 2). When the stale DWN(UID 1) arrives at "w", it does NOT
  // match the watch on UID 2, so neither "p" nor "w" receives a spurious
  // Terminated for the live child.
  run uidClashPreRestartWitnessTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(restart("p"))
      .then(deliverUnwatch("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(recreateChild)
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(unwatch("w", "c"))
      .then(deliverUnwatch("c"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(deliverDWN("w"))
      .expect(and {
        invariant,
        actorUid.get("c") == 2,
        phase.get("c") == Open,
        watchingUid.get(("p", "c")) == 2,
        watchingUid.get(("w", "c")) == 2,
        normal.get("p") == List(),
        normal.get("w") == List(),
        delivered == List(),
      })

  // #1542 (UidClashTest.scala:104 "not arrive after restart"), in the order an
  // executor that runs every pending message before the next input takes:
  // "p" watches "c", restarts (preRestart unwatches and stops "c"), the old
  // child's DWN reaches "p" while it watches nothing, and "p" creates "c"
  // again under the same name and watches the new incarnation. No Terminated
  // reaches "p", and "p" watches the new "c".
  run uidClashRecreatedChildIsWatchedAfreshTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(restart("p"))
      .then(deliverUnwatch("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(recreateChild)
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .expect(and {
        invariant,
        actorUid.get("c") == 2,
        phase.get("c") == Open,
        watching.get("p") == Set("c"),
        watchingUid.get(("p", "c")) == 2,
        childHeld,
        normal.get("p") == List(),
        delivered == List(),
      })

  // 12. IgnoreUidOnDWN (#1542, UidClashTest): matching DWN by path name alone
  //     without comparing UID causes the stale DWN(UID 1) to match the watch
  //     registered for the recreated child (UID 2) and deliver Terminated for
  //     the live child.
  run ignoreUidOnDwnTest =
    initWith(IgnoreUidOnDWN)
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(restart("p"))
      .then(deliverUnwatch("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(recreateChild)
      .then(unwatch("w", "c"))
      .then(deliverUnwatch("c"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(deliverDWN("w"))
      .expect(and {
        not(noStaleUidTerminated),
        not(invariant),
        staleUidDelivered,
        phase.get("c") == Open,
        terminatedQueued.get("w").contains("c"),
      })

  // Witness 8: Direct external DWN to a non-watching actor is ignored
  // (DeathWatchSpec.scala:256-265, #1309, #1792).
  run externalDwnIgnoredWhenNotWatchingTest =
    init
      .then(injectExternalDWN("w", "x"))
      .then(deliverDWN("w"))
      .expect(and {
        invariant,
        delivered == List(),
        normal.get("w") == List(),
        deadLetters == List(),
      })

  // Witness 9: Unwatching then re-watching delivers exactly one Terminated
  // after the watchee stops (DeathWatchSpec.scala:168-192, #1790, #1791).
  run unwatchRewatchWitnessTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(unwatch("w", "c"))
      .then(deliverUnwatch("c"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        not(childHeld),
        delivered == List(("w", "c", true)),
        deliveredCount.get(("w", "c")) == 1,
        deadLetters == List(),
      })

  // Witness 10: External watcher "w" receives Terminated("c") when "c" stops,
  // contrasting directly with dropExternalWatchersOnStopTest
  // (DeathWatchSpec.scala:153-166, #1789).
  run externalWatcherNotifiedOnStopTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        not(childHeld),
        delivered == List(("w", "c", true)),
        deliveredCount.get(("w", "c")) == 1,
        deadLetters == List(),
      })

  // 13. DropExternalWatchersOnStop: finishStop omits external watchers (#1789 / #1166).
  //     Extends to deliverDWN("w").fail() so the trace proves the DWN for "w"
  //     was omitted (sys["w"] is empty), not merely unprocessed.
  run dropExternalWatchersOnStopTest =
    initWith(DropExternalWatchersOnStop)
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .expect(not(allWatchersNotifiedOnStop) and not(invariant))
      .then(deliverDWN("p"))
      .expect(and {
        not(allWatchersNotifiedOnStop),
        not(invariant),
        not(childHeld),
        delivered == List(),
      })
      .then(deliverDWN("w"))
      .fail()

  // 14. DeliverDwnWhenNotWatching after unwatch: delayed DWN after unwatch
  //     erroneously enqueues Terminated (#1790).
  run deliverDwnAfterUnwatchTest =
    initWith(DeliverDwnWhenNotWatching)
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(unwatch("w", "c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("w"))
      .expect(not(noTerminatedWithoutWatch) and not(invariant))
      .then(receiveTerminated("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(invariant),
        delivered == List(("w", "c", false)),
      })

  // 15. ReceiveUnwatchedTerminated: receiveTerminated ignores terminatedQueued
  //     cancellation after unwatch (#1791 / #1118).
  run receiveUnwatchedTerminatedTest =
    initWith(ReceiveUnwatchedTerminated)
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(unwatch("w", "x"))
      .then(receiveTerminated("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(invariant),
        delivered == List(("w", "x", false)),
      })

  // 16. DeliverDwnWhenNotWatching on external DWN: direct DWN to a non-watching
  //     actor erroneously enqueues Terminated (#1792 / #1309).
  run externalDwnWhenNotWatchingTest =
    initWith(DeliverDwnWhenNotWatching)
      .then(injectExternalDWN("w", "x"))
      .then(deliverDWN("w"))
      .expect(not(noTerminatedWithoutWatch) and not(invariant))
      .then(receiveTerminated("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(invariant),
        delivered == List(("w", "x", false)),
      })

  // 17. ReceiveUnwatchedTerminated after two watch/deliverDWN cycles before
  //     unwatch: the second deliverDWN collapses into the existing
  //     terminatedQueued entry (DeathWatch.scala:118-120), so unwatch cancels
  //     all pending cycles and receiveTerminated violates
  //     noTerminatedWithoutWatch.
  run receiveUnwatchedAfterDoubleWatchTest =
    initWith(ReceiveUnwatchedTerminated)
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(unwatch("w", "x"))
      .then(receiveTerminated("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(invariant),
        delivered == List(("w", "x", false)),
      })

  // Witness 11: Direct external DWN while a prior Terminated is already in
  // terminatedQueued is ignored in Ok mode (DeathWatch.scala:100-119):
  // normal["w"] keeps only 1 Terminated("x"), spuriousTerminatedQueued stays
  // false, and receiveTerminated delivers exactly once (#1916).
  run externalDwnIgnoredWhileTerminatedQueuedTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(injectExternalDWN("w", "x"))
      .then(deliverDWN("w"))
      .expect(and {
        invariant,
        not(spuriousTerminatedQueued),
        normal.get("w").length() == 1,
        terminatedQueued.get("w").contains("x"),
      })
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        not(spuriousTerminatedQueued),
        normal.get("w") == List(),
        delivered == List(("w", "x", false)),
        deliveredCount.get(("w", "x")) == 1,
        deadLetters == List(),
      })

  // 18. DeliverDwnWhenNotWatching while a prior Terminated is already in
  //     terminatedQueued: a second external DWN while not watching must not
  //     silently enqueue another Terminated into normal (DeathWatch.scala:104-114).
  run deliverExternalDwnWhileTerminatedQueuedTest =
    initWith(DeliverDwnWhenNotWatching)
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(injectExternalDWN("w", "x"))
      .then(deliverDWN("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(invariant),
        spuriousTerminatedQueued,
        normal.get("w").length() == 2,
      })
}
