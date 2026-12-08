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
// | stoppedWatcherReceivesTerminated (#1922) | DeathWatchSpec.scala:134-142 (notify with one    | Executor::handle_system(DWN) -> Terminated delivery     |
// |                      | Terminated message when an Actor is stopped)                 | (quiescent safety projection of EARS-DW-017)            |
//
// Scope and limitations (what this model intentionally omits):
// - Temporal liveness ("eventually Terminated arrives"): the current
//   Apalache-based `quint verify` (`quint-verify.yml`) cannot check `temporal`
//   properties non-interactively, so temporal reachability is owned by the
//   ported Rust Spec (`crates/fraktor-actor/tests/death_watch_spec.rs:312-324`).
//   Its quiescent safety projection (`stoppedWatcherReceivesTerminated`: an
//   owed stop notification is never silently dropped between `deliverDWN` and
//   `receiveTerminated`) and the other safety properties are enforced by
//   `invariant` (#1789, #1790, #1791, #1792, #1797, #1922).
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

  // Flat system message in a flat Set (avoids Apalache Map-of-List explosion, #1930):
  //   kind: 0 = Watch(dst=watchee, actor=watcher)
  //         1 = Unwatch(dst=watchee, actor=watcher)
  //         2 = DWN(dst=watcher, actor=watchee)
  type Sys = {
    dst: str,
    kind: int,
    actor: str,
    notifiesParent: bool,
    uid: int,
    seq: int,
  }

  // Flat normal-mailbox Terminated entry: (dst=watcher, actor=watchee, uid, seq).
  type TermMsg = (str, str, int, int)

  type DeadEvent =
    | Dead(str)
    | Suppressed(str)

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
  // In Ok mode "o" is behaviorally identical to "w" (sameSystem is only
  // used by watchForeignClosedFault), so step explores the symmetric
  // representative "w" while witnesses test "o" explicitly (#1930).
  pure val StepLiveCells = Set("p", "c", "w")
  pure val StepCells = Set("p", "c", "w", "x")
  pure val StepActors = Set("p", "c", "w", "x", "d")

  pure val KindWatch = 0
  pure val KindUnwatch = 1
  pure val KindDWN = 2

  pure def sameSystem(a: str, b: str): bool =
    OtherSystem.contains(a) == OtherSystem.contains(b)

  var phase: str -> Phase
  // Flat relation sets (watcher, watchee) / (watchee, watcher) instead of Map-of-Set (#1930).
  var watching: Set[(str, str)]
  var watchedBy: Set[(str, str)]
  var terminatedQueued: Set[(str, str)]
  // Flat in-flight message sets with per-enqueue monotonic seq for FIFO order (#1930).
  var sys: Set[Sys]
  var normalMsgs: Set[TermMsg]
  var nextSeq: int
  // Per-actor count of queued normal Terminated messages (observed by MBT).
  var normal: str -> int
  var childHeld: bool
  var parentDwnHandled: bool
  // Observer logs for MBT replay (not scanned by invariants).
  // Each delivered entry is (watcher, watchee, childWasAlreadyFreed).
  var delivered: List[(str, str, bool)]
  var deadLetters: List[DeadEvent]
  // Parent's preRestart stopped child "c", and "p" has not watched "c" again since.
  var parentRestartUnwatched: bool
  // #1542 (UidClashTest): incarnation UID of "c" (all other actors keep UID 1)
  // and the UID of "c" each watcher is currently watching / has queued.
  var childUid: int
  var watchingChildUid: str -> int
  var terminatedChildUid: str -> int
  // Safety-monitor state updated from actual action transitions (no list scans in Apalache, #1930).
  var badClosedWatch: bool
  var badDeadWatch: bool
  var badDeadUnwatch: bool
  var badDeadDwn: bool
  var parentDeliveredBeforeChildFreed: bool
  var deliveredWhileLive: bool
  var staleUidDelivered: bool
  var spuriousTerminatedQueued: bool
  var unqueuedTerminatedDelivered: bool
  var duplicateFinishDwn: bool
  var expectedFinishDwn: Set[(str, str)]
  var sentFinishDwn: Set[(str, str)]
  // #1922 (EARS-DW-017): (watcher, watchee) pairs owed a Terminated after
  // finishStop(watchee) while watcher stays Open and has not unwatched.
  var owedTerminated: Set[(str, str)]

  pure def zeroLiveMap: str -> int =
    LiveInitCells.mapBy(_ => 0)

  pure def initPhase: str -> Phase =
    Map("p" -> Open, "c" -> Open, "w" -> Open, "x" -> Closed, "d" -> Closed, "o" -> Open)

  pure def uidOf(cu: int, a: str): int =
    if (a == "c") cu else 1

  pure def mkWatch(dst: str, w: str, seq: int): Sys =
    { dst: dst, kind: KindWatch, actor: w, notifiesParent: false, uid: 0, seq: seq }

  pure def mkUnwatch(dst: str, w: str, seq: int): Sys =
    { dst: dst, kind: KindUnwatch, actor: w, notifiesParent: false, uid: 0, seq: seq }

  pure def mkDwn(dst: str, a: str, np: bool, u: int, seq: int): Sys =
    { dst: dst, kind: KindDWN, actor: a, notifiesParent: np, uid: u, seq: seq }

  action init: bool = all {
    phase' = initPhase,
    watching' = Set(),
    watchedBy' = Set(),
    terminatedQueued' = Set(),
    sys' = Set(),
    normalMsgs' = Set(),
    nextSeq' = 0,
    normal' = zeroLiveMap,
    childHeld' = true,
    parentDwnHandled' = false,
    delivered' = List(),
    deadLetters' = List(),
    parentRestartUnwatched' = false,
    childUid' = 1,
    watchingChildUid' = zeroLiveMap,
    terminatedChildUid' = zeroLiveMap,
    badClosedWatch' = false,
    badDeadWatch' = false,
    badDeadUnwatch' = false,
    badDeadDwn' = false,
    parentDeliveredBeforeChildFreed' = false,
    deliveredWhileLive' = false,
    staleUidDelivered' = false,
    spuriousTerminatedQueued' = false,
    unqueuedTerminatedDelivered' = false,
    duplicateFinishDwn' = false,
    expectedFinishDwn' = Set(),
    sentFinishDwn' = Set(),
    owedTerminated' = Set(),
  }

  // Action 1: ActorContext::watch / watch_with (DeathWatch.scala:36-66).
  // Optimistically inserts (s, t) into watching before sending Watch(s, t),
  // to t's own cell even when t is in another actor system.
  action watch(s: str, t: str): bool = all {
    s.in(LiveInitCells),
    t.in(Actors),
    phase.get(s) == Open,
    s != t,
    not(watching.contains((s, t))),
    watching' = watching.union(Set((s, t))),
    sys' = sys.union(Set(mkWatch(t, s, nextSeq))),
    nextSeq' = nextSeq + 1,
    phase' = phase,
    watchedBy' = watchedBy,
    terminatedQueued' = terminatedQueued,
    normalMsgs' = normalMsgs,
    normal' = normal,
    childHeld' = childHeld,
    parentDwnHandled' = parentDwnHandled,
    delivered' = delivered,
    deadLetters' = deadLetters,
    parentRestartUnwatched' =
      if (s == "p" and t == "c") false else parentRestartUnwatched,
    childUid' = childUid,
    watchingChildUid' =
      if (t == "c") watchingChildUid.set(s, childUid) else watchingChildUid,
    terminatedChildUid' = terminatedChildUid,
    badClosedWatch' = badClosedWatch,
    badDeadWatch' = badDeadWatch,
    badDeadUnwatch' = badDeadUnwatch,
    badDeadDwn' = badDeadDwn,
    parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
    deliveredWhileLive' = deliveredWhileLive,
    staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
    duplicateFinishDwn' = duplicateFinishDwn,
    expectedFinishDwn' = expectedFinishDwn,
    sentFinishDwn' = sentFinishDwn,
    owedTerminated' = owedTerminated,
  }

  // Action 2: ActorContext::unwatch (DeathWatch.scala:68-80).
  // Sends Unwatch only if currently watching; unconditionally removes (s, t)
  // from terminatedQueued.
  action unwatch(s: str, t: str): bool = all {
    s.in(LiveInitCells),
    t.in(Actors),
    phase.get(s) == Open,
    s != t,
    watching.contains((s, t)) or terminatedQueued.contains((s, t)),
    val wasWatching = watching.contains((s, t))
    all {
      watching' = watching.exclude(Set((s, t))),
      terminatedQueued' = terminatedQueued.exclude(Set((s, t))),
      sys' = if (wasWatching) sys.union(Set(mkUnwatch(t, s, nextSeq))) else sys,
      nextSeq' = nextSeq + 1,
      phase' = phase,
      watchedBy' = watchedBy,
      normalMsgs' = normalMsgs,
      normal' = normal,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched,
      childUid' = childUid,
      watchingChildUid' = if (t == "c") watchingChildUid.set(s, 0) else watchingChildUid,
      terminatedChildUid' = terminatedChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      deliveredWhileLive' = deliveredWhileLive,
      staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      expectedFinishDwn' = expectedFinishDwn,
      sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated.exclude(Set((s, t))),
    }
  }

  // Action 3: addWatcher on an open or stopping cell (DeathWatch.scala:183-197).
  action deliverWatch(t: str): bool = {
    val matching = sys.filter(m => m.dst == t and m.kind == KindWatch)
    all {
      t.in(LiveInitCells),
      phase.get(t) != Closed,
      matching != Set(),
      nondet msg = oneOf(matching)
      all {
        sys.forall(o => o.dst != t or msg.seq <= o.seq),
        sys' = sys.exclude(Set(msg)),
        watchedBy' =
          if (msg.actor != t) watchedBy.union(Set((t, msg.actor)))
          else watchedBy,
        phase' = phase,
        watching' = watching,
        terminatedQueued' = terminatedQueued,
        normalMsgs' = normalMsgs,
        nextSeq' = nextSeq,
        normal' = normal,
        childHeld' = childHeld,
        parentDwnHandled' = parentDwnHandled,
        delivered' = delivered,
        deadLetters' = deadLetters,
        parentRestartUnwatched' = parentRestartUnwatched,
        childUid' = childUid,
        watchingChildUid' = watchingChildUid,
        terminatedChildUid' = terminatedChildUid,
        badClosedWatch' = badClosedWatch,
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        badDeadDwn' = badDeadDwn,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        deliveredWhileLive' = deliveredWhileLive,
        staleUidDelivered' = staleUidDelivered,
        spuriousTerminatedQueued' = spuriousTerminatedQueued,
        unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
        duplicateFinishDwn' = duplicateFinishDwn,
        expectedFinishDwn' = expectedFinishDwn,
        sentFinishDwn' = sentFinishDwn,
        owedTerminated' = owedTerminated,
      }
    }
  }

  // Action 4: remWatcher on an open or stopping cell (DeathWatch.scala:199-216).
  action deliverUnwatch(t: str): bool = {
    val matching = sys.filter(m => m.dst == t and m.kind == KindUnwatch)
    all {
      t.in(LiveInitCells),
      phase.get(t) != Closed,
      matching != Set(),
      nondet msg = oneOf(matching)
      all {
        sys.forall(o => o.dst != t or msg.seq <= o.seq),
        sys' = sys.exclude(Set(msg)),
        watchedBy' = watchedBy.exclude(Set((t, msg.actor))),
        phase' = phase,
        watching' = watching,
        terminatedQueued' = terminatedQueued,
        normalMsgs' = normalMsgs,
        nextSeq' = nextSeq,
        normal' = normal,
        childHeld' = childHeld,
        parentDwnHandled' = parentDwnHandled,
        delivered' = delivered,
        deadLetters' = deadLetters,
        parentRestartUnwatched' = parentRestartUnwatched,
        childUid' = childUid,
        watchingChildUid' = watchingChildUid,
        terminatedChildUid' = terminatedChildUid,
        badClosedWatch' = badClosedWatch,
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        badDeadDwn' = badDeadDwn,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        deliveredWhileLive' = deliveredWhileLive,
        staleUidDelivered' = staleUidDelivered,
        spuriousTerminatedQueued' = spuriousTerminatedQueued,
        unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
        duplicateFinishDwn' = duplicateFinishDwn,
        expectedFinishDwn' = expectedFinishDwn,
        sentFinishDwn' = sentFinishDwn,
        owedTerminated' = owedTerminated,
      }
    }
  }

  // Action 5: watchedActorTerminated + handleChildTerminated
  // (DeathWatch.scala:100-124, FaultHandling.scala:274-301).
  action deliverDWN(s: str): bool = {
    val matching = sys.filter(m => m.dst == s and m.kind == KindDWN)
    all {
      s.in(LiveInitCells),
      phase.get(s) != Closed,
      matching != Set(),
      nondet d = oneOf(matching)
      val wUid = if (d.actor == "c") watchingChildUid.get(s) else 1
      val isWatching = watching.contains((s, d.actor)) and (wUid == d.uid)
      val enqueueTerminated = isWatching and phase.get(s) == Open
      val isParentCleanup = s == "p" and d.actor == "c" and d.notifiesParent and d.uid == childUid
      val enqueuedWhileNotWatching =
        enqueueTerminated and (not(watching.contains((s, d.actor))) or phase.get(s) != Open)
      val enqueuedStaleUid =
        enqueueTerminated and watching.contains((s, d.actor)) and d.actor == "c" and watchingChildUid.get(s) != d.uid
      all {
        sys.forall(o => o.dst != s or d.seq <= o.seq),
        sys' = sys.exclude(Set(d)),
        watching' =
          if (isWatching) watching.exclude(Set((s, d.actor)))
          else watching,
        normalMsgs' =
          if (enqueueTerminated) normalMsgs.union(Set((s, d.actor, d.uid, nextSeq)))
          else normalMsgs,
        nextSeq' = nextSeq + 1,
        normal' =
          if (enqueueTerminated) normal.set(s, normal.get(s) + 1)
          else normal,
        terminatedQueued' =
          if (enqueueTerminated) terminatedQueued.union(Set((s, d.actor)))
          else terminatedQueued,
        childHeld' = if (isParentCleanup) false else childHeld,
        parentDwnHandled' = if (isParentCleanup) true else parentDwnHandled,
        phase' = phase,
        watchedBy' = watchedBy,
        delivered' = delivered,
        deadLetters' = deadLetters,
        parentRestartUnwatched' = parentRestartUnwatched,
        childUid' = childUid,
        watchingChildUid' =
          if (isWatching and d.actor == "c") watchingChildUid.set(s, 0)
          else watchingChildUid,
        terminatedChildUid' =
          if (enqueueTerminated and d.actor == "c") terminatedChildUid.set(s, d.uid)
          else terminatedChildUid,
        badClosedWatch' = badClosedWatch,
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        badDeadDwn' = badDeadDwn,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        deliveredWhileLive' = deliveredWhileLive,
        staleUidDelivered' = (staleUidDelivered or enqueuedStaleUid),
        spuriousTerminatedQueued' = (spuriousTerminatedQueued or enqueuedWhileNotWatching),
        unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
        duplicateFinishDwn' = duplicateFinishDwn,
        expectedFinishDwn' = expectedFinishDwn,
        sentFinishDwn' = sentFinishDwn,
        owedTerminated' = owedTerminated,
      }
    }
  }

  // Action 6: receivedTerminated in ActorCell.invoke (DeathWatch.scala:82-95).
  // Delivers Terminated only when (s, a) is still in terminatedQueued;
  // otherwise drops the cancelled notice.
  action receiveTerminated(s: str): bool = {
    val matching = normalMsgs.filter(m => m._1 == s)
    all {
      s.in(LiveInitCells),
      phase.get(s) == Open,
      matching != Set(),
      nondet term = oneOf(matching)
      val a = term._2
      val u = term._3
      val queued = terminatedQueued.contains((s, a))
      val freed = not(childHeld) or u < uidOf(childUid, a)
      val didDeliver = queued
      val deliveredLive = didDeliver and phase.get(a) != Closed and not(u < uidOf(childUid, a))
      all {
        matching.forall(o => term._4 <= o._4),
        normalMsgs' = normalMsgs.exclude(Set(term)),
        nextSeq' = nextSeq,
        normal' = normal.set(s, if (normal.get(s) > 0) normal.get(s) - 1 else 0),
        terminatedQueued' =
          if (queued) terminatedQueued.exclude(Set((s, a)))
          else terminatedQueued,
        delivered' =
          if (didDeliver) delivered.append((s, a, freed))
          else delivered,
        phase' = phase,
        watching' = watching,
        watchedBy' = watchedBy,
        sys' = sys,
        childHeld' = childHeld,
        parentDwnHandled' = parentDwnHandled,
        deadLetters' = deadLetters,
        parentRestartUnwatched' = parentRestartUnwatched,
        childUid' = childUid,
        watchingChildUid' = watchingChildUid,
        terminatedChildUid' = terminatedChildUid,
        badClosedWatch' = badClosedWatch,
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        badDeadDwn' = badDeadDwn,
        parentDeliveredBeforeChildFreed' =
          (parentDeliveredBeforeChildFreed or (didDeliver and s == "p" and a == "c" and not(freed))),
        deliveredWhileLive' = (deliveredWhileLive or deliveredLive),
        staleUidDelivered' = staleUidDelivered,
        spuriousTerminatedQueued' = spuriousTerminatedQueued,
        unqueuedTerminatedDelivered' = (unqueuedTerminatedDelivered or (didDeliver and not(queued))),
        duplicateFinishDwn' = duplicateFinishDwn,
        expectedFinishDwn' = expectedFinishDwn,
        sentFinishDwn' = sentFinishDwn,
        owedTerminated' = if (queued) owedTerminated.exclude(Set((s, a))) else owedTerminated,
      }
    }
  }

  // Action 7: T1 terminate + unwatchWatchedActors
  // (FaultHandling.scala:180-211, DeathWatch.scala:166-176).
  action beginStop(t: str): bool = all {
    t.in(LiveInitCells),
    phase.get(t) == Open,
    val unwatchMsgs = watching.filter(p => p._1 == t).map(p => mkUnwatch(p._2, t, nextSeq))
    all {
      phase' = phase.set(t, Stopping),
      watching' = watching.filter(p => p._1 != t),
      terminatedQueued' = terminatedQueued.filter(p => p._1 != t),
      sys' = sys.union(unwatchMsgs),
      nextSeq' = nextSeq + 1,
      watchedBy' = watchedBy,
      normalMsgs' = normalMsgs,
      normal' = normal,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched,
      childUid' = childUid,
      watchingChildUid' = watchingChildUid,
      terminatedChildUid' = terminatedChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      deliveredWhileLive' = deliveredWhileLive,
      staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      expectedFinishDwn' = expectedFinishDwn,
      sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated.filter(p => p._1 != t),
    }
  }

  // Action 8: T3 close mailbox + T4 parent-first DWN + tellWatchersWeDied
  // (FaultHandling.scala:256-272, DeathWatch.scala:134-164).
  action finishStop(t: str): bool = all {
    t.in(LiveInitCells),
    phase.get(t) == Stopping,
    // Parent waits for its child to finish terminating before closing.
    (t == "p") implies not(childHeld),
    val watchers = watchedBy.filter(p => p._1 == t).map(p => p._2)
    val isChild = t == "c"
    val u = uidOf(childUid, t)
    val requiredFinishDwn =
      if (isChild) watchers.map(w => (w, t)).union(Set(("p", t)))
      else watchers.map(w => (w, t))
    val dwnMsgs =
      if (isChild)
        watchers.exclude(Set("p")).map(w => mkDwn(w, t, false, u, nextSeq)).union(Set(mkDwn("p", t, true, u, nextSeq)))
      else
        watchers.map(w => mkDwn(w, t, false, u, nextSeq))
    val hasDupInBatch =
      dwnMsgs.exists(m1 => dwnMsgs.exists(m2 => m1 != m2 and m1.dst == m2.dst and m1.actor == m2.actor))
    val hasDupAcross =
      dwnMsgs.exists(m => sentFinishDwn.contains((m.dst, m.actor)))
    val newlyOwed =
      watching
        .filter(p =>
          p._2 == t
            and phase.get(p._1) == Open
            and (not(isChild) or watchingChildUid.get(p._1) == childUid)
        )
    all {
      phase' = phase.set(t, Closed),
      watchedBy' = watchedBy.filter(p => p._1 != t),
      sys' = sys.union(dwnMsgs),
      nextSeq' = nextSeq + 1,
      watching' = watching,
      terminatedQueued' = terminatedQueued,
      normalMsgs' = normalMsgs,
      normal' = normal,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched,
      childUid' = childUid,
      watchingChildUid' = watchingChildUid,
      terminatedChildUid' = terminatedChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      deliveredWhileLive' = deliveredWhileLive,
      staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = (duplicateFinishDwn or hasDupInBatch or hasDupAcross),
      expectedFinishDwn' = expectedFinishDwn.union(requiredFinishDwn),
      sentFinishDwn' = sentFinishDwn.union(dwnMsgs.map(m => (m.dst, m.actor))),
      owedTerminated' = owedTerminated.union(newlyOwed),
    }
  }

  // Action 9: Closed-mailbox and deadLetters system-message routing
  // (ActorRef.scala:643-728, Executor::route_closed_system_message).
  action routeClosed(t: str): bool = {
    val dstMsgs = sys.filter(m => m.dst == t)
    all {
      t.in(Actors),
      phase.get(t) == Closed,
      dstMsgs != Set(),
      nondet msg = oneOf(dstMsgs)
      val sysPopped = sys.exclude(Set(msg))
      val shouldAnswer = msg.kind == KindWatch and t != "d" and msg.actor != "d"
      val u = uidOf(childUid, t)
      val addedSys =
        if (shouldAnswer) Set(mkDwn(msg.actor, t, false, u, nextSeq))
        else Set()
      val answeredWithDwn =
        addedSys.exists(m =>
          m.dst == msg.actor and m.kind == KindDWN and m.actor == t and not(m.notifiesParent)
        )
      val closedWatchBroken = shouldAnswer and not(answeredWithDwn)
      // 0 = none, 1 = Suppressed("DWN"), 2 = Dead("Watch"), 3 = Dead("Unwatch"),
      // 4 = Suppressed("Unwatch"), 5 = Dead("DWN")
      val deadEv = if (msg.kind == KindDWN) 1 else 0
      all {
        dstMsgs.forall(o => msg.seq <= o.seq),
        sys' = sysPopped.union(addedSys),
        nextSeq' = nextSeq + 1,
        normalMsgs' = normalMsgs,
        normal' = normal,
        deadLetters' =
          if (deadEv == 1) deadLetters.append(Suppressed("DWN"))
          else if (deadEv == 2) deadLetters.append(Dead("Watch"))
          else if (deadEv == 3) deadLetters.append(Dead("Unwatch"))
          else if (deadEv == 4) deadLetters.append(Suppressed("Unwatch"))
          else if (deadEv == 5) deadLetters.append(Dead("DWN"))
          else deadLetters,
        phase' = phase,
        watching' = watching,
        watchedBy' = watchedBy,
        terminatedQueued' = terminatedQueued,
        childHeld' = childHeld,
        parentDwnHandled' = parentDwnHandled,
        delivered' = delivered,
        parentRestartUnwatched' = parentRestartUnwatched,
        childUid' = childUid,
        watchingChildUid' = watchingChildUid,
        terminatedChildUid' = terminatedChildUid,
        badClosedWatch' = (badClosedWatch or closedWatchBroken),
        badDeadWatch' = (badDeadWatch or deadEv == 2),
        badDeadUnwatch' = (badDeadUnwatch or deadEv == 3 or deadEv == 4),
        badDeadDwn' = (badDeadDwn or deadEv == 5),
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        deliveredWhileLive' = deliveredWhileLive,
        staleUidDelivered' = staleUidDelivered,
        spuriousTerminatedQueued' = spuriousTerminatedQueued,
        unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
        duplicateFinishDwn' = duplicateFinishDwn,
        expectedFinishDwn' = expectedFinishDwn,
        sentFinishDwn' = sentFinishDwn,
        owedTerminated' = owedTerminated,
      }
    }
  }

  // Action 10: a restart of the parent "p" by its supervisor
  // (FaultHandling.scala:92-114 faultRecreate) runs the default preRestart
  // (Actor.scala:627-633): for each child, context.unwatch(child), then
  // context.stop(child). The child's stop is beginStop of the child.
  action restart(t: str): bool = all {
    t == "p",
    phase.get(t) == Open,
    childHeld,
    phase.get("c") == Open,
    val wasWatching = watching.contains((t, "c"))
    val childUnwatches = watching.filter(p => p._1 == "c").map(p => mkUnwatch(p._2, "c", nextSeq))
    val parentUnwatch = if (wasWatching) Set(mkUnwatch("c", t, nextSeq)) else Set()
    val sentUnwatches = childUnwatches.union(parentUnwatch)
    all {
      phase' = phase.set("c", Stopping),
      watching' = watching.filter(p => p._1 != "c" and p != (t, "c")),
      terminatedQueued' = terminatedQueued.filter(p => p._1 != "c" and p != (t, "c")),
      sys' = sys.union(sentUnwatches),
      nextSeq' = nextSeq + 1,
      parentRestartUnwatched' = true,
      watchedBy' = watchedBy,
      normalMsgs' = normalMsgs,
      normal' = normal,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      childUid' = childUid,
      watchingChildUid' = watchingChildUid.set(t, 0),
      terminatedChildUid' = terminatedChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      deliveredWhileLive' = deliveredWhileLive,
      staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      expectedFinishDwn' = expectedFinishDwn,
      sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated.filter(p => p._1 != "c" and p != ("p", "c")),
    }
  }

  // Action 11: #1542 (UidClashTest.scala:67-80): after old child "c" has
  // terminated and freed its name in "p", "p" recreates a new child with the
  // same name "c" and a new UID (incarnation 2).
  action recreateChild: bool = all {
    phase.get("p") == Open,
    phase.get("c") == Closed,
    not(childHeld),
    childUid < 2,
    sys.forall(m => m.dst != "c"),
    terminatedQueued.forall(p => p._2 != "c"),
    phase' = phase.set("c", Open),
    childUid' = childUid + 1,
    childHeld' = true,
    parentDwnHandled' = false,
    watchedBy' = watchedBy.filter(p => p._1 != "c"),
    parentRestartUnwatched' = false,
    watching' = watching,
    terminatedQueued' = terminatedQueued,
    sys' = sys,
    nextSeq' = nextSeq,
    normalMsgs' = normalMsgs.filter(m => m._1 != "c"),
    normal' = normal.set("c", 0),
    delivered' = delivered,
    deadLetters' = deadLetters,
    watchingChildUid' = watchingChildUid,
    terminatedChildUid' = terminatedChildUid,
    badClosedWatch' = badClosedWatch,
    badDeadWatch' = badDeadWatch,
    badDeadUnwatch' = badDeadUnwatch,
    badDeadDwn' = badDeadDwn,
    parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
    deliveredWhileLive' = deliveredWhileLive,
    staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
    duplicateFinishDwn' = duplicateFinishDwn,
    expectedFinishDwn' = expectedFinishDwn.filter(e => e._2 != "c"),
    sentFinishDwn' = sentFinishDwn.filter(e => e._2 != "c"),
    owedTerminated' = owedTerminated,
  }

  // Action 12: Direct external DeathWatchNotification injection to an
  // unwatched live actor (DeathWatchSpec.scala:256-265, #1309, #1792).
  // Uses notifiesParent = false so it never interferes with parentDwnHandled.
  action injectExternalDWN(s: str, t: str): bool = all {
    s.in(LiveInitCells),
    t.in(Cells),
    s != t,
    phase.get(s) == Open,
    phase.get(t) == Closed,
    not(watching.contains((s, t))),
    sys' = sys.union(Set(mkDwn(s, t, false, uidOf(childUid, t), nextSeq))),
    nextSeq' = nextSeq + 1,
    phase' = phase,
    watching' = watching,
    watchedBy' = watchedBy,
    terminatedQueued' = terminatedQueued,
    normalMsgs' = normalMsgs,
    normal' = normal,
    childHeld' = childHeld,
    parentDwnHandled' = parentDwnHandled,
    delivered' = delivered,
    deadLetters' = deadLetters,
    parentRestartUnwatched' = parentRestartUnwatched,
    childUid' = childUid,
    watchingChildUid' = watchingChildUid,
    terminatedChildUid' = terminatedChildUid,
    badClosedWatch' = badClosedWatch,
    badDeadWatch' = badDeadWatch,
    badDeadUnwatch' = badDeadUnwatch,
    badDeadDwn' = badDeadDwn,
    parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
    deliveredWhileLive' = deliveredWhileLive,
    staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
    duplicateFinishDwn' = duplicateFinishDwn,
    expectedFinishDwn' = expectedFinishDwn,
    sentFinishDwn' = sentFinishDwn,
    owedTerminated' = owedTerminated,
  }

  // --- Negative-control fault actions (excluded from step for Apalache, #1930) ---

  action watchSelfFault(s: str, t: str): bool = all {
    s.in(LiveInitCells),
    t.in(Actors),
    phase.get(s) == Open,
    not(watching.contains((s, t))),
    watching' = watching.union(Set((s, t))),
    sys' = sys.union(Set(mkWatch(t, s, nextSeq))),
    nextSeq' = nextSeq + 1,
    phase' = phase, watchedBy' = watchedBy, terminatedQueued' = terminatedQueued,
    normalMsgs' = normalMsgs, normal' = normal, childHeld' = childHeld,
    parentDwnHandled' = parentDwnHandled, delivered' = delivered,
    deadLetters' = deadLetters,
    parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
    watchingChildUid' = watchingChildUid, terminatedChildUid' = terminatedChildUid,
    badClosedWatch' = badClosedWatch,
    badDeadWatch' = badDeadWatch,
    badDeadUnwatch' = badDeadUnwatch,
    badDeadDwn' = badDeadDwn,
    parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
    deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
    duplicateFinishDwn' = duplicateFinishDwn,
    expectedFinishDwn' = expectedFinishDwn, sentFinishDwn' = sentFinishDwn,
    owedTerminated' = owedTerminated,
  }

  action watchForeignClosedFault(s: str, t: str): bool = all {
    s.in(LiveInitCells),
    t.in(Actors),
    phase.get(s) == Open,
    s != t,
    not(sameSystem(s, t)),
    not(watching.contains((s, t))),
    watching' = watching.union(Set((s, t))),
    sys' = sys.union(Set(mkDwn(s, t, false, uidOf(childUid, t), nextSeq))),
    nextSeq' = nextSeq + 1,
    phase' = phase, watchedBy' = watchedBy, terminatedQueued' = terminatedQueued,
    normalMsgs' = normalMsgs, normal' = normal, childHeld' = childHeld,
    parentDwnHandled' = parentDwnHandled, delivered' = delivered,
    deadLetters' = deadLetters,
    parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
    watchingChildUid' = watchingChildUid, terminatedChildUid' = terminatedChildUid,
    badClosedWatch' = badClosedWatch,
    badDeadWatch' = badDeadWatch,
    badDeadUnwatch' = badDeadUnwatch,
    badDeadDwn' = badDeadDwn,
    parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
    deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
    duplicateFinishDwn' = duplicateFinishDwn,
    expectedFinishDwn' = expectedFinishDwn, sentFinishDwn' = sentFinishDwn,
    owedTerminated' = owedTerminated,
  }

  action beginStopKeepWatchingFault(t: str): bool = all {
    t.in(LiveInitCells),
    phase.get(t) == Open,
    phase' = phase.set(t, Stopping),
    watching' = watching, watchedBy' = watchedBy, terminatedQueued' = terminatedQueued,
    sys' = sys, nextSeq' = nextSeq, normalMsgs' = normalMsgs, normal' = normal,
    childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
    delivered' = delivered, deadLetters' = deadLetters,
    parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
    watchingChildUid' = watchingChildUid, terminatedChildUid' = terminatedChildUid,
    badClosedWatch' = badClosedWatch,
    badDeadWatch' = badDeadWatch,
    badDeadUnwatch' = badDeadUnwatch,
    badDeadDwn' = badDeadDwn,
    parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
    deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
    duplicateFinishDwn' = duplicateFinishDwn,
    expectedFinishDwn' = expectedFinishDwn, sentFinishDwn' = sentFinishDwn,
    owedTerminated' = owedTerminated,
  }

  action finishStopWatchersBeforeParentFault(t: str): bool = all {
    t == "c",
    phase.get(t) == Stopping,
    val watchers = watchedBy.filter(p => p._1 == t).map(p => p._2)
    val u = uidOf(childUid, t)
    val requiredFinishDwn = watchers.map(w => (w, t)).union(Set(("p", t)))
    // Sends watcher DWN (notifiesParent=false, seq=nextSeq) BEFORE parent DWN (notifiesParent=true, seq=nextSeq+1).
    val dwnMsgs =
      watchers.map(w => mkDwn(w, t, false, u, nextSeq))
        .union(Set(mkDwn("p", t, true, u, nextSeq + 1)))
    val nextSys = sys.union(dwnMsgs)
    val emittedDwn = nextSys.exclude(sys).filter(m => m.kind == KindDWN and m.actor == t)
    val hasDupInBatch =
      emittedDwn.exists(m1 => emittedDwn.exists(m2 => m1 != m2 and m1.dst == m2.dst and m1.actor == m2.actor))
    val hasDupAcross =
      emittedDwn.exists(m => sentFinishDwn.contains((m.dst, m.actor)))
    all {
      phase' = phase.set(t, Closed),
      watchedBy' = watchedBy.filter(p => p._1 != t),
      sys' = nextSys,
      nextSeq' = nextSeq + 2,
      watching' = watching, terminatedQueued' = terminatedQueued,
      normalMsgs' = normalMsgs, normal' = normal,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      watchingChildUid' = watchingChildUid, terminatedChildUid' = terminatedChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = (duplicateFinishDwn or hasDupInBatch or hasDupAcross),
      expectedFinishDwn' = expectedFinishDwn.union(requiredFinishDwn),
      sentFinishDwn' = sentFinishDwn.union(emittedDwn.map(m => (m.dst, m.actor))),
      owedTerminated' = owedTerminated,
    }
  }

  action finishStopDoubleDwnFault(t: str): bool = all {
    t == "c",
    phase.get(t) == Stopping,
    val watchers = watchedBy.filter(p => p._1 == t).map(p => p._2)
    val u = uidOf(childUid, t)
    val requiredFinishDwn = watchers.map(w => (w, t)).union(Set(("p", t)))
    val dwnMsgs =
      Set(mkDwn("p", t, true, u, nextSeq))
        .union(watchers.map(w => mkDwn(w, t, false, u, nextSeq + 1)))
    val nextSys = sys.union(dwnMsgs)
    val emittedDwn = nextSys.exclude(sys).filter(m => m.kind == KindDWN and m.actor == t)
    val hasDupInBatch =
      emittedDwn.exists(m1 => emittedDwn.exists(m2 => m1 != m2 and m1.dst == m2.dst and m1.actor == m2.actor))
    val hasDupAcross =
      emittedDwn.exists(m => sentFinishDwn.contains((m.dst, m.actor)))
    all {
      phase' = phase.set(t, Closed),
      watchedBy' = watchedBy.filter(p => p._1 != t),
      sys' = nextSys,
      nextSeq' = nextSeq + 2,
      watching' = watching, terminatedQueued' = terminatedQueued,
      normalMsgs' = normalMsgs, normal' = normal,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      watchingChildUid' = watchingChildUid, terminatedChildUid' = terminatedChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = (duplicateFinishDwn or hasDupInBatch or hasDupAcross),
      expectedFinishDwn' = expectedFinishDwn.union(requiredFinishDwn),
      sentFinishDwn' = sentFinishDwn.union(emittedDwn.map(m => (m.dst, m.actor))),
      owedTerminated' = owedTerminated,
    }
  }

  action finishStopDropExternalWatchersFault(t: str): bool = all {
    t.in(LiveInitCells),
    phase.get(t) == Stopping,
    val watchers = watchedBy.filter(p => p._1 == t).map(p => p._2)
    val isChild = t == "c"
    val u = uidOf(childUid, t)
    val requiredFinishDwn =
      if (isChild) watchers.map(w => (w, t)).union(Set(("p", t)))
      else watchers.map(w => (w, t))
    val dwnMsgs = if (isChild) Set(mkDwn("p", t, true, u, nextSeq)) else Set()
    val nextSys = sys.union(dwnMsgs)
    val emittedDwn = nextSys.exclude(sys).filter(m => m.kind == KindDWN and m.actor == t)
    val hasDupInBatch =
      emittedDwn.exists(m1 => emittedDwn.exists(m2 => m1 != m2 and m1.dst == m2.dst and m1.actor == m2.actor))
    val hasDupAcross =
      emittedDwn.exists(m => sentFinishDwn.contains((m.dst, m.actor)))
    all {
      phase' = phase.set(t, Closed),
      watchedBy' = watchedBy.filter(p => p._1 != t),
      sys' = nextSys,
      nextSeq' = if (dwnMsgs.size() > 0) nextSeq + 1 else nextSeq,
      watching' = watching, terminatedQueued' = terminatedQueued,
      normalMsgs' = normalMsgs, normal' = normal,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      watchingChildUid' = watchingChildUid, terminatedChildUid' = terminatedChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = (duplicateFinishDwn or hasDupInBatch or hasDupAcross),
      expectedFinishDwn' = expectedFinishDwn.union(requiredFinishDwn),
      sentFinishDwn' = sentFinishDwn.union(emittedDwn.map(m => (m.dst, m.actor))),
      owedTerminated' = owedTerminated,
    }
  }

  action routeClosedNoAnswerFault(t: str): bool = {
    val dstMsgs = sys.filter(m => m.dst == t)
    val matching = dstMsgs.filter(m => m.kind == KindWatch)
    all {
      t.in(Actors),
      phase.get(t) == Closed,
      matching.size() > 0,
      nondet msg = oneOf(matching)
      val sysPopped = sys.exclude(Set(msg))
      val shouldAnswer = t != "d" and msg.actor != "d"
      val nextSys = sysPopped
      val nextNormalMsgs = normalMsgs
      val answeredWithDwn =
        nextSys.exclude(sysPopped).exists(m =>
          m.dst == msg.actor and m.kind == KindDWN and m.actor == t and not(m.notifiesParent)
        )
      val closedWatchBroken = shouldAnswer and (not(answeredWithDwn) or nextNormalMsgs != normalMsgs)
      all {
        dstMsgs.forall(o => msg.seq <= o.seq),
        sys' = nextSys,
        nextSeq' = nextSeq,
        badClosedWatch' = (badClosedWatch or closedWatchBroken),
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        badDeadDwn' = badDeadDwn,
        phase' = phase, watching' = watching, watchedBy' = watchedBy,
        terminatedQueued' = terminatedQueued, normalMsgs' = nextNormalMsgs, normal' = normal,
        childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
        delivered' = delivered, deadLetters' = deadLetters,
        parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
        watchingChildUid' = watchingChildUid, terminatedChildUid' = terminatedChildUid,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
        spuriousTerminatedQueued' = spuriousTerminatedQueued,
        unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
        duplicateFinishDwn' = duplicateFinishDwn,
        expectedFinishDwn' = expectedFinishDwn, sentFinishDwn' = sentFinishDwn,
        owedTerminated' = owedTerminated,
      }
    }
  }

  action routeClosedAsNormalFault(t: str): bool = {
    val dstMsgs = sys.filter(m => m.dst == t)
    val matching = dstMsgs.filter(m => m.kind == KindWatch)
    all {
      t.in(Actors),
      phase.get(t) == Closed,
      matching.size() > 0,
      nondet msg = oneOf(matching)
      val sysPopped = sys.exclude(Set(msg))
      val shouldAnswer = t != "d" and msg.actor != "d"
      val u = uidOf(childUid, t)
      val nextSys = sysPopped
      val nextNormalMsgs = normalMsgs.union(Set((msg.actor, t, u, nextSeq)))
      val answeredWithDwn =
        nextSys.exclude(sysPopped).exists(m =>
          m.dst == msg.actor and m.kind == KindDWN and m.actor == t and not(m.notifiesParent)
        )
      val closedWatchBroken = shouldAnswer and (not(answeredWithDwn) or nextNormalMsgs != normalMsgs)
      all {
        dstMsgs.forall(o => msg.seq <= o.seq),
        sys' = nextSys,
        nextSeq' = nextSeq + 1,
        normalMsgs' = nextNormalMsgs,
        normal' = normal.set(msg.actor, normal.get(msg.actor) + 1),
        badClosedWatch' = (badClosedWatch or closedWatchBroken),
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        badDeadDwn' = badDeadDwn,
        phase' = phase, watching' = watching, watchedBy' = watchedBy,
        terminatedQueued' = terminatedQueued,
        childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
        delivered' = delivered, deadLetters' = deadLetters,
        parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
        watchingChildUid' = watchingChildUid, terminatedChildUid' = terminatedChildUid,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
        spuriousTerminatedQueued' = spuriousTerminatedQueued,
        unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
        duplicateFinishDwn' = duplicateFinishDwn,
        expectedFinishDwn' = expectedFinishDwn, sentFinishDwn' = sentFinishDwn,
        owedTerminated' = owedTerminated,
      }
    }
  }

  action routeClosedUnwatchPublishesFault(t: str): bool = {
    val dstMsgs = sys.filter(m => m.dst == t)
    val matching = dstMsgs.filter(m => m.kind == KindUnwatch)
    all {
      t.in(Actors),
      phase.get(t) == Closed,
      matching.size() > 0,
      nondet msg = oneOf(matching)
      all {
        dstMsgs.forall(o => msg.seq <= o.seq),
        sys' = sys.exclude(Set(msg)),
        nextSeq' = nextSeq,
        deadLetters' = deadLetters.append(Dead("Unwatch")),
        badDeadUnwatch' = true,
        phase' = phase, watching' = watching, watchedBy' = watchedBy,
        terminatedQueued' = terminatedQueued, normalMsgs' = normalMsgs, normal' = normal,
        childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
        delivered' = delivered, parentRestartUnwatched' = parentRestartUnwatched,
        childUid' = childUid, watchingChildUid' = watchingChildUid,
        terminatedChildUid' = terminatedChildUid, badClosedWatch' = badClosedWatch,
        badDeadWatch' = badDeadWatch,
        badDeadDwn' = badDeadDwn,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
        spuriousTerminatedQueued' = spuriousTerminatedQueued,
        unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
        duplicateFinishDwn' = duplicateFinishDwn,
        expectedFinishDwn' = expectedFinishDwn, sentFinishDwn' = sentFinishDwn,
        owedTerminated' = owedTerminated,
      }
    }
  }

  action routeClosedDwnAsDeadLetterFault(t: str): bool = {
    val dstMsgs = sys.filter(m => m.dst == t)
    val matching = dstMsgs.filter(m => m.kind == KindDWN)
    all {
      t.in(Actors),
      phase.get(t) == Closed,
      matching.size() > 0,
      nondet msg = oneOf(matching)
      all {
        dstMsgs.forall(o => msg.seq <= o.seq),
        sys' = sys.exclude(Set(msg)),
        nextSeq' = nextSeq,
        deadLetters' = deadLetters.append(Dead("DWN")),
        badDeadDwn' = true,
        phase' = phase, watching' = watching, watchedBy' = watchedBy,
        terminatedQueued' = terminatedQueued, normalMsgs' = normalMsgs, normal' = normal,
        childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
        delivered' = delivered, parentRestartUnwatched' = parentRestartUnwatched,
        childUid' = childUid, watchingChildUid' = watchingChildUid,
        terminatedChildUid' = terminatedChildUid, badClosedWatch' = badClosedWatch,
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
        spuriousTerminatedQueued' = spuriousTerminatedQueued,
        unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
        duplicateFinishDwn' = duplicateFinishDwn,
        expectedFinishDwn' = expectedFinishDwn, sentFinishDwn' = sentFinishDwn,
        owedTerminated' = owedTerminated,
      }
    }
  }

  action deliverDwnIgnoreIfNotWatchingFault(s: str): bool = {
    val dstMsgs = sys.filter(m => m.dst == s)
    val matching = dstMsgs.filter(m => m.kind == KindDWN)
    all {
      s.in(LiveInitCells),
      phase.get(s) != Closed,
      matching.size() > 0,
      nondet d = oneOf(matching)
      val wUid = if (d.actor == "c") watchingChildUid.get(s) else 1
      val isWatching = watching.contains((s, d.actor)) and (wUid == d.uid)
      val isParentCleanup = s == "p" and d.actor == "c" and d.notifiesParent and d.uid == childUid
      all {
        dstMsgs.forall(o => d.seq <= o.seq),
        sys' = sys.exclude(Set(d)),
        nextSeq' = nextSeq,
        parentDwnHandled' = if (isParentCleanup) true else parentDwnHandled,
        childHeld' = if (isParentCleanup and isWatching) false else childHeld,
        phase' = phase, watching' = watching, watchedBy' = watchedBy,
        terminatedQueued' = terminatedQueued, normalMsgs' = normalMsgs, normal' = normal,
        delivered' = delivered, deadLetters' = deadLetters,
        parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
        watchingChildUid' = watchingChildUid, terminatedChildUid' = terminatedChildUid,
        badClosedWatch' = badClosedWatch,
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        badDeadDwn' = badDeadDwn,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
        spuriousTerminatedQueued' = spuriousTerminatedQueued,
        unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
        duplicateFinishDwn' = duplicateFinishDwn,
        expectedFinishDwn' = expectedFinishDwn, sentFinishDwn' = sentFinishDwn,
        owedTerminated' = owedTerminated,
      }
    }
  }

  action deliverDwnIgnoreUidFault(s: str): bool = {
    val dstMsgs = sys.filter(m => m.dst == s)
    val matching = dstMsgs.filter(m => m.kind == KindDWN)
    all {
      s.in(LiveInitCells),
      phase.get(s) != Closed,
      matching.size() > 0,
      nondet d = oneOf(matching)
      val isWatching = watching.contains((s, d.actor))
      val enqueueTerminated = isWatching and phase.get(s) == Open
      val nextNormalMsgs =
        if (enqueueTerminated) normalMsgs.union(Set((s, d.actor, d.uid, nextSeq)))
        else normalMsgs
      val newlyEnqueued = nextNormalMsgs.exclude(normalMsgs)
      val enqueuedWhileNotWatching =
        newlyEnqueued.exists(m => not(watching.contains((m._1, m._2))) or phase.get(m._1) != Open)
      val enqueuedStaleUid =
        newlyEnqueued.exists(m =>
          watching.contains((m._1, m._2)) and m._2 == "c" and watchingChildUid.get(m._1) != m._3
        )
      all {
        dstMsgs.forall(o => d.seq <= o.seq),
        sys' = sys.exclude(Set(d)),
        nextSeq' = if (enqueueTerminated) nextSeq + 1 else nextSeq,
        watching' = if (isWatching) watching.exclude(Set((s, d.actor))) else watching,
        normalMsgs' = nextNormalMsgs,
        normal' = if (enqueueTerminated) normal.set(s, normal.get(s) + 1) else normal,
        terminatedQueued' = if (enqueueTerminated) terminatedQueued.union(Set((s, d.actor))) else terminatedQueued,
        watchingChildUid' = if (isWatching and d.actor == "c") watchingChildUid.set(s, 0) else watchingChildUid,
        terminatedChildUid' = if (enqueueTerminated and d.actor == "c") terminatedChildUid.set(s, d.uid) else terminatedChildUid,
        staleUidDelivered' = (staleUidDelivered or enqueuedStaleUid),
        spuriousTerminatedQueued' = (spuriousTerminatedQueued or enqueuedWhileNotWatching),
        phase' = phase, watchedBy' = watchedBy, childHeld' = childHeld,
        parentDwnHandled' = parentDwnHandled, delivered' = delivered,
        deadLetters' = deadLetters,
        parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
        badClosedWatch' = badClosedWatch,
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        badDeadDwn' = badDeadDwn,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        deliveredWhileLive' = deliveredWhileLive,
        unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
        duplicateFinishDwn' = duplicateFinishDwn,
        expectedFinishDwn' = expectedFinishDwn, sentFinishDwn' = sentFinishDwn,
        owedTerminated' = owedTerminated,
      }
    }
  }

  action deliverDwnWhenNotWatchingFault(s: str): bool = {
    val dstMsgs = sys.filter(m => m.dst == s)
    val matching = dstMsgs.filter(m => m.kind == KindDWN)
    all {
      s.in(LiveInitCells),
      phase.get(s) == Open,
      matching.size() > 0,
      nondet d = oneOf(matching)
      val nextNormalMsgs = normalMsgs.union(Set((s, d.actor, d.uid, nextSeq)))
      val newlyEnqueued = nextNormalMsgs.exclude(normalMsgs)
      val enqueuedWhileNotWatching =
        newlyEnqueued.exists(m => not(watching.contains((m._1, m._2))) or phase.get(m._1) != Open)
      val enqueuedStaleUid =
        newlyEnqueued.exists(m =>
          watching.contains((m._1, m._2)) and m._2 == "c" and watchingChildUid.get(m._1) != m._3
        )
      all {
        dstMsgs.forall(o => d.seq <= o.seq),
        sys' = sys.exclude(Set(d)),
        nextSeq' = nextSeq + 1,
        normalMsgs' = nextNormalMsgs,
        normal' = normal.set(s, normal.get(s) + 1),
        terminatedQueued' = terminatedQueued.union(Set((s, d.actor))),
        terminatedChildUid' = if (d.actor == "c") terminatedChildUid.set(s, d.uid) else terminatedChildUid,
        spuriousTerminatedQueued' = (spuriousTerminatedQueued or enqueuedWhileNotWatching),
        staleUidDelivered' = (staleUidDelivered or enqueuedStaleUid),
        phase' = phase, watching' = watching, watchedBy' = watchedBy,
        childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
        delivered' = delivered, deadLetters' = deadLetters,
        parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
        watchingChildUid' = watchingChildUid, badClosedWatch' = badClosedWatch,
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        badDeadDwn' = badDeadDwn,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        deliveredWhileLive' = deliveredWhileLive,
        unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
        duplicateFinishDwn' = duplicateFinishDwn,
        expectedFinishDwn' = expectedFinishDwn, sentFinishDwn' = sentFinishDwn,
        owedTerminated' = owedTerminated,
      }
    }
  }

  // #1922 (EARS-DW-017): deliverDWN drops Terminated instead of enqueueing it.
  action deliverDwnDropTerminatedFault(s: str): bool = {
    val dstMsgs = sys.filter(m => m.dst == s)
    val matching = dstMsgs.filter(m => m.kind == KindDWN)
    all {
      s.in(LiveInitCells),
      phase.get(s) != Closed,
      matching.size() > 0,
      nondet d = oneOf(matching)
      val wUid = if (d.actor == "c") watchingChildUid.get(s) else 1
      val isWatching = watching.contains((s, d.actor)) and (wUid == d.uid)
      all {
        dstMsgs.forall(o => d.seq <= o.seq),
        sys' = sys.exclude(Set(d)),
        nextSeq' = nextSeq,
        watching' = if (isWatching) watching.exclude(Set((s, d.actor))) else watching,
        watchingChildUid' = if (isWatching and d.actor == "c") watchingChildUid.set(s, 0) else watchingChildUid,
        phase' = phase, watchedBy' = watchedBy, terminatedQueued' = terminatedQueued,
        normalMsgs' = normalMsgs, normal' = normal, childHeld' = childHeld,
        parentDwnHandled' = parentDwnHandled, delivered' = delivered,
        deadLetters' = deadLetters,
        parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
        terminatedChildUid' = terminatedChildUid, badClosedWatch' = badClosedWatch,
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        badDeadDwn' = badDeadDwn,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
        spuriousTerminatedQueued' = spuriousTerminatedQueued,
        unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
        duplicateFinishDwn' = duplicateFinishDwn,
        expectedFinishDwn' = expectedFinishDwn, sentFinishDwn' = sentFinishDwn,
        owedTerminated' = owedTerminated,
      }
    }
  }

  action receiveTerminatedUnwatchedFault(s: str): bool = {
    val matching = normalMsgs.filter(m => m._1 == s)
    all {
      s.in(LiveInitCells),
      phase.get(s) == Open,
      matching.size() > 0,
      nondet term = oneOf(matching)
      val a = term._2
      val u = term._3
      val inQueued = terminatedQueued.contains((s, a))
      val freed = not(childHeld) or u < uidOf(childUid, a)
      val nextDelivered = delivered.append((s, a, freed))
      val didDeliver = nextDelivered.length() > delivered.length()
      all {
        matching.forall(o => term._4 <= o._4),
        normalMsgs' = normalMsgs.exclude(Set(term)),
        nextSeq' = nextSeq,
        normal' = normal.set(s, if (normal.get(s) > 0) normal.get(s) - 1 else 0),
        terminatedQueued' = terminatedQueued.exclude(Set((s, a))),
        delivered' = nextDelivered,
        unqueuedTerminatedDelivered' = (unqueuedTerminatedDelivered or (didDeliver and not(inQueued))),
        owedTerminated' = owedTerminated.exclude(Set((s, a))),
        phase' = phase, watching' = watching, watchedBy' = watchedBy, sys' = sys,
        childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
        deadLetters' = deadLetters,
        parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
        watchingChildUid' = watchingChildUid, terminatedChildUid' = terminatedChildUid,
        badClosedWatch' = badClosedWatch,
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        badDeadDwn' = badDeadDwn,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
        spuriousTerminatedQueued' = spuriousTerminatedQueued,
        duplicateFinishDwn' = duplicateFinishDwn,
        expectedFinishDwn' = expectedFinishDwn, sentFinishDwn' = sentFinishDwn,
      }
    }
  }

  action restartKeepWatchFault(t: str): bool = all {
    t == "p",
    phase.get(t) == Open,
    childHeld,
    phase.get("c") == Open,
    val childUnwatches = watching.filter(p => p._1 == "c").map(p => mkUnwatch(p._2, "c", nextSeq))
    all {
      phase' = phase.set("c", Stopping),
      watching' = watching.filter(p => p._1 != "c"),
      terminatedQueued' = terminatedQueued.filter(p => p._1 != "c"),
      sys' = sys.union(childUnwatches),
      nextSeq' = if (childUnwatches.size() > 0) nextSeq + 1 else nextSeq,
      parentRestartUnwatched' = true,
      watchedBy' = watchedBy, normalMsgs' = normalMsgs, normal' = normal,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, deadLetters' = deadLetters,
      childUid' = childUid, watchingChildUid' = watchingChildUid,
      terminatedChildUid' = terminatedChildUid, badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      expectedFinishDwn' = expectedFinishDwn, sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated.filter(p => p._1 != "c"),
    }
  }

  action step = any {
    nondet s = oneOf(StepLiveCells)
    nondet t = oneOf(StepActors)
    watch(s, t),
    nondet s = oneOf(StepLiveCells)
    nondet t = oneOf(StepActors)
    unwatch(s, t),
    nondet t = oneOf(StepLiveCells)
    deliverWatch(t),
    nondet t = oneOf(StepLiveCells)
    deliverUnwatch(t),
    nondet s = oneOf(StepLiveCells)
    deliverDWN(s),
    nondet s = oneOf(StepLiveCells)
    receiveTerminated(s),
    nondet t = oneOf(StepLiveCells)
    beginStop(t),
    nondet t = oneOf(StepLiveCells)
    finishStop(t),
    nondet t = oneOf(StepActors)
    routeClosed(t),
    restart("p"),
    recreateChild,
    nondet s = oneOf(StepLiveCells)
    nondet t = oneOf(StepCells)
    injectExternalDWN(s, t),
  }

  // --- 13 Invariants ---

  // 1. No actor ever includes itself in watching or watchedBy.
  val noSelfWatch = and {
    watching.forall(p => p._1 != p._2),
    watchedBy.forall(p => p._1 != p._2),
  }

  // 2. Watch to a closed mailbox (watchee != d && watcher != d) answers with
  //    system DWN(watchee, false, false), never drops, never bypasses to normal
  //    queue, and never becomes a DeadLetter.
  val closedWatchAnswered = and {
    not(badClosedWatch),
    not(badDeadWatch),
  }

  // 3. Unwatch to a closed mailbox produces neither DeadLetter nor SuppressedDeadLetter.
  val closedUnwatchSilent = not(badDeadUnwatch)

  // 4. DWN to a closed watcher produces only SuppressedDeadLetter, never DeadLetter.
  val dwnSuppressed = not(badDeadDwn)

  // 5. Terminated is only queued or delivered for pairs with an active
  //    (non-cancelled) watch cycle (unwatch/stop/restart cancel pending
  //    cycles; #1790, #1791, #1792, #1916).
  val noTerminatedWithoutWatch = and {
    not(spuriousTerminatedQueued),
    not(unqueuedTerminatedDelivered),
  }

  // 6. At most one termination notice per watch cycle and at most one
  //    finishStop DWN per (recipient, stoppedActor).
  val noDuplicateNotice = and {
    not(unqueuedTerminatedDelivered),
    not(duplicateFinishDwn),
  }

  // 7. When parent "p" receives Terminated for child "c", childHeld is already
  //    false (handleChildTerminated finished); and once "p" handles "c"'s
  //    parent DWN, childHeld must be false even if "p" was not watching "c".
  val parentBeforeWatchers = and {
    not(parentDeliveredBeforeChildFreed),
    parentDwnHandled implies not(childHeld),
  }

  // 8. A stopping or closed actor keeps neither watching nor terminatedQueued entries.
  val stoppingWatcherUnwatches = and {
    watching.forall(p => phase.get(p._1) == Open),
    terminatedQueued.forall(p => phase.get(p._1) == Open),
  }

  // 9. A Terminated is queued or delivered only for an actor that has
  //    stopped (or an older incarnation whose UID is strictly less than the
  //    current incarnation): a watch of a live cell of another system is not
  //    answered as from a closed target.
  val noticeOnlyAfterStop = and {
    terminatedQueued.forall(p =>
      phase.get(p._2) == Closed or (p._2 == "c" and terminatedChildUid.get(p._1) < childUid)
    ),
    not(deliveredWhileLive),
  }

  // 10. After its preRestart, a parent neither watches the children it
  //     stopped nor has their Terminated queued, until it watches them again.
  val preRestartUnwatches =
    parentRestartUnwatched implies (
      not(watching.contains(("p", "c"))) and not(terminatedQueued.contains(("p", "c")))
    )

  // 11. #1542 (UidClashTest): a stale DWN carrying an older UID never matches
  //     a watch registered for a newer incarnation of the same path name.
  val noStaleUidTerminated = not(staleUidDelivered)

  // 12. Every watcher registered in watchedBy[t] at finishStop(t) (plus parent
  //     "p" for child "c") receives a finishStop DWN (DeathWatchSpec.scala:153-166,
  //     DeathWatch.scala:134-164, #1789 / #1166).
  val allWatchersNotifiedOnStop =
    expectedFinishDwn.forall(pair => sentFinishDwn.contains(pair))

  // 13. #1922 (EARS-DW-017, DeathWatchSpec.scala:134-142, DeathWatch.scala:100-120):
  //     If t stopped while w was watching t and w stayed Open without unwatching,
  //     then until w receives Terminated(t), the notification remains in flight
  //     (either awaiting deliverDWN via watching or awaiting receiveTerminated
  //     via terminatedQueued) and is never silently dropped.
  val stoppedWatcherReceivesTerminated =
    owedTerminated.forall(p => watching.contains(p) or terminatedQueued.contains(p))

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
    stoppedWatcherReceivesTerminated,
  }

  // --- Condition (b): Positive Witnesses ---

  // Witness 1: Watching an already-closed mailbox ("x") goes through
  // routeClosed -> DWN(false, false) -> deliverDWN -> receiveTerminated.
  run closedWatchWitnessTest =
    init
      .then(watch("w", "x"))
      .expect(invariant and watching.contains(("w", "x")))
      .then(routeClosed("x"))
      .expect(invariant and sys == Set(mkDwn("w", "x", false, 1, 1)))
      .then(deliverDWN("w"))
      .expect(invariant and not(watching.contains(("w", "x"))) and terminatedQueued.contains(("w", "x")))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "x", false)),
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
      .expect(invariant and sys.map(m => (m.dst, m.kind, m.actor, m.notifiesParent, m.uid)) == Set(("p", KindDWN, "c", true, 1), ("w", KindDWN, "c", false, 1)))
      .then(deliverDWN("p"))
      .expect(invariant and not(childHeld) and terminatedQueued.contains(("p", "c")))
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
        normal.get("p") == 0,
      })

  // Witness 5: "w" watches "o", a cell of another actor system, and gets
  // its Terminated only after "o" has stopped (#449).
  run crossSystemWatchWitnessTest =
    init
      .then(watch("w", "o"))
      .then(deliverWatch("o"))
      .expect(invariant and watchedBy == Set(("o", "w")) and delivered == List())
      .then(beginStop("o"))
      .then(finishStop("o"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "o", false)),
        watching == Set(),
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
      .expect(invariant and not(watching.contains(("p", "c"))) and sys == Set(mkUnwatch("c", "p", 1)))
      .then(deliverUnwatch("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .expect(and {
        invariant,
        not(childHeld),
        phase.get("c") == Closed,
        normal.get("p") == 0,
        delivered == List(),
      })

  // Witness 4: Exercises all actions in Ok mode.
  run allActionsWitnessTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(unwatch("w", "c"))
      .then(deliverUnwatch("c"))
      .expect(invariant and watchedBy == Set())
      .then(watch("w", "d"))
      .then(routeClosed("d"))
      .expect(invariant and sys == Set() and deadLetters == List())
      .then(unwatch("w", "d"))
      .then(routeClosed("d"))
      .expect(invariant and deadLetters == List())
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(unwatch("w", "x"))
      .then(receiveTerminated("w"))
      .expect(invariant and delivered == List())
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(beginStop("w"))
      .then(finishStop("w"))
      .then(routeClosed("w"))
      .expect(invariant and deadLetters == List(Suppressed("DWN")))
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

  // --- Condition (a): Negative-Control Fault Modes ---

  // 1. NoClosedWatchAnswer: closed mailbox drops Watch without sending DWN.
  run noClosedWatchAnswerTest =
    init
      .then(watch("w", "x"))
      .then(routeClosedNoAnswerFault("x"))
      .expect(not(closedWatchAnswered) and not(invariant))

  // 2. ClosedWatchAsNormal: closed mailbox pushes Terminated directly to normal queue.
  run closedWatchAsNormalTest =
    init
      .then(watch("w", "x"))
      .then(routeClosedAsNormalFault("x"))
      .expect(not(closedWatchAnswered) and not(invariant))

  // 3. KeepWatchingWhileStopping: beginStop fails to clear watching/terminatedQueued.
  run keepWatchingWhileStoppingTest =
    init
      .then(watch("w", "c"))
      .then(beginStopKeepWatchingFault("w"))
      .expect(not(stoppingWatcherUnwatches) and not(invariant))

  // 4. WatchersBeforeParent: parent receives watcher Terminated while childHeld is true
  //    even though the parent cleanup DWN (notifiesParent=true) is also queued behind it.
  run watchersBeforeParentTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStopWatchersBeforeParentFault("c"))
      .expect(and {
        sys.exists(m => m.dst == "p" and m.kind == KindDWN and not(m.notifiesParent)),
        sys.exists(m => m.dst == "p" and m.kind == KindDWN and m.notifiesParent),
      })
      .then(deliverDWN("p"))
      .then(receiveTerminated("p"))
      .expect(and {
        not(parentBeforeWatchers),
        not(invariant),
        childHeld,
        delivered == List(("p", "c", false)),
      })

  // 5. DoubleDWN: finishStop sends DWN to parent twice (as parent and as watcher).
  run doubleDwnTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStopDoubleDwnFault("c"))
      .expect(not(noDuplicateNotice) and not(invariant))

  // 6. UnwatchPublishes: closed mailbox publishes DeadLetter for Unwatch.
  run unwatchPublishesTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(unwatch("w", "x"))
      .then(routeClosedUnwatchPublishesFault("x"))
      .expect(not(closedUnwatchSilent) and not(invariant))

  // 7. DWNAsDeadLetter: closed watcher publishes DWN as DeadLetter instead of SuppressedDeadLetter.
  run dwnAsDeadLetterTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(beginStop("w"))
      .then(finishStop("w"))
      .then(routeClosedDwnAsDeadLetterFault("w"))
      .expect(not(dwnSuppressed) and not(invariant))

  // 8. IgnoreDWNIfNotWatching: parent skips handleChildTerminated when not watching child.
  run ignoreDwnIfNotWatchingTest =
    init
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDwnIgnoreIfNotWatchingFault("p"))
      .expect(not(parentBeforeWatchers) and not(invariant))

  // 9. SelfWatch: actor registers itself in watching/watchedBy.
  run selfWatchTest =
    init
      .then(watchSelfFault("w", "w"))
      .expect(not(noSelfWatch) and not(invariant))

  // 10. ForeignWatchAnsweredAsClosed: before #449, a Watch for a cell of
  //     another system is answered as from a closed target, and "w" gets the
  //     Terminated of "o" while "o" is alive.
  run foreignWatchAnsweredAsClosedTest =
    init
      .then(watchForeignClosedFault("w", "o"))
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
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(restartKeepWatchFault("p"))
      .expect(not(preRestartUnwatches) and not(invariant))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(receiveTerminated("p"))
      .expect(and {
        not(childHeld),
        delivered == List(("p", "c", true)),
      })

  // Witness 7 (#1542, UidClashTest.scala:67-80).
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
        childUid == 2,
        phase.get("c") == Open,
        watchingChildUid.get("p") == 2,
        watchingChildUid.get("w") == 2,
        normal.get("p") == 0,
        normal.get("w") == 0,
        delivered == List(),
      })

  // #1542 (UidClashTest.scala:104 "not arrive after restart").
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
        childUid == 2,
        phase.get("c") == Open,
        watching == Set(("p", "c")),
        watchingChildUid.get("p") == 2,
        childHeld,
        normal.get("p") == 0,
        delivered == List(),
      })

  // 12. IgnoreUidOnDWN (#1542, UidClashTest).
  run ignoreUidOnDwnTest =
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
      .then(unwatch("w", "c"))
      .then(deliverUnwatch("c"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(deliverDwnIgnoreUidFault("w"))
      .expect(and {
        not(noStaleUidTerminated),
        not(invariant),
        staleUidDelivered,
        phase.get("c") == Open,
        terminatedQueued.contains(("w", "c")),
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
        normal.get("w") == 0,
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
        deadLetters == List(),
      })

  // 13. DropExternalWatchersOnStop: finishStop omits external watchers (#1789 / #1166).
  run dropExternalWatchersOnStopTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStopDropExternalWatchersFault("c"))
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
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(unwatch("w", "c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDwnWhenNotWatchingFault("w"))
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
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(unwatch("w", "x"))
      .then(receiveTerminatedUnwatchedFault("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(invariant),
        delivered == List(("w", "x", false)),
      })

  // 16. DeliverDwnWhenNotWatching on external DWN: direct DWN to a non-watching
  //     actor erroneously enqueues Terminated (#1792 / #1309).
  run externalDwnWhenNotWatchingTest =
    init
      .then(injectExternalDWN("w", "x"))
      .then(deliverDwnWhenNotWatchingFault("w"))
      .expect(not(noTerminatedWithoutWatch) and not(invariant))
      .then(receiveTerminated("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(invariant),
        delivered == List(("w", "x", false)),
      })

  // 17. ReceiveUnwatchedTerminated after two watch/deliverDWN cycles before
  //     unwatch (DeathWatch.scala:118-120).
  run receiveUnwatchedAfterDoubleWatchTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(unwatch("w", "x"))
      .then(receiveTerminatedUnwatchedFault("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(invariant),
        delivered == List(("w", "x", false)),
      })

  // Witness 11: Direct external DWN while a prior Terminated is already in
  // terminatedQueued is ignored in Ok mode (#1916).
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
        normal.get("w") == 1,
        terminatedQueued.contains(("w", "x")),
      })
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        not(spuriousTerminatedQueued),
        normal.get("w") == 0,
        delivered == List(("w", "x", false)),
        deadLetters == List(),
      })

  // 18. DeliverDwnWhenNotWatching while a prior Terminated is already in
  //     terminatedQueued (#1916).
  run deliverExternalDwnWhileTerminatedQueuedTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(injectExternalDWN("w", "x"))
      .then(deliverDwnWhenNotWatchingFault("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(invariant),
        spuriousTerminatedQueued,
        normal.get("w") == 2,
      })

  // 19. DropTerminatedOnDeliverDwn (#1922, EARS-DW-017, DeathWatchSpec.scala:134-142):
  //     deliverDWN drops the Terminated instead of enqueueing it to normal["w"],
  //     leaving owedTerminated("w", "c") with neither watching nor terminatedQueued.
  run dropTerminatedOnDeliverDwnTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDwnDropTerminatedFault("w"))
      .expect(and {
        not(stoppedWatcherReceivesTerminated),
        not(invariant),
        not(childHeld),
        normal.get("w") == 0,
        delivered == List(),
      })

  // Witness 12: Watch -> Unwatch -> Watch queued before delivery preserves
  // distinctness and FIFO order, leaving "w" registered in watchedBy("c").
  run watchUnwatchWatchBeforeDeliveryWitnessTest =
    init
      .then(watch("w", "c"))
      .then(unwatch("w", "c"))
      .then(watch("w", "c"))
      .expect(invariant and sys.size() == 3)
      .then(deliverWatch("c"))
      .then(deliverUnwatch("c"))
      .then(deliverWatch("c"))
      .expect(invariant and watchedBy.contains(("c", "w")))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "c", true)),
        deadLetters == List(),
      })

  // Witness 13: Normal mailbox delivers queued Terminated messages in FIFO order.
  run normalMailboxFifoWitnessTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "x", true), ("w", "c", true)),
      })

  // 20. DropTerminatedOnInFlightWatch (#1922, EARS-DW-017):
  //     "c" finishes stopping before deliverWatch("c") runs; routeClosed("c")
  //     answers the in-flight Watch with DWN, and dropping Terminated there
  //     still violates stoppedWatcherReceivesTerminated.
  run dropTerminatedOnInFlightWatchTest =
    init
      .then(watch("w", "c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(routeClosed("c"))
      .then(deliverDwnDropTerminatedFault("w"))
      .expect(and {
        not(stoppedWatcherReceivesTerminated),
        not(invariant),
        not(childHeld),
        normal.get("w") == 0,
        delivered == List(),
      })

  // Witness 14 / 21: Stopping watcher registered in watchedBy("c") must still
  // receive a finishStop DWN; omitting it fails allWatchersNotifiedOnStop.
  run stoppingWatcherNotifiedOnStopWitnessTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("w"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .expect(and {
        invariant,
        allWatchersNotifiedOnStop,
        expectedFinishDwn.contains(("w", "c")),
        sentFinishDwn.contains(("w", "c")),
      })

  run stoppingWatcherDroppedOnStopTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("w"))
      .then(beginStop("c"))
      .then(finishStopDropExternalWatchersFault("c"))
      .expect(and {
        not(allWatchersNotifiedOnStop),
        not(invariant),
        expectedFinishDwn.contains(("w", "c")),
        not(sentFinishDwn.contains(("w", "c"))),
      })
}
