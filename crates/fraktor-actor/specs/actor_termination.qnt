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

// The start, the stop and the supervision of actors in a tree, once all of
// them are system messages (stages 4a and 4b of #234:
// docs/design/issue-234-multithread-executor.md, sections 11.12 and 11.13).
// It mirrors Pekko's ActorCell: `actorOf` reserves the child's name in the
// parent and puts Create on the child's own system queue
// (dungeon/Children.makeChild, dungeon/Dispatch.init); Create builds the
// instance and runs preStart (ActorCell.create); Terminate stops the children
// and waits for them (ActorCell.terminate); the last child's notice lets the
// parent go on with what it waited for (FaultHandling.handleChildTerminated:
// finishCreate, finishRecreate, finishTerminate); finishTerminate runs
// postStop, closes the mailbox, tells the parent and then the watchers.
//
// Supervision (stage 4b) is Pekko's dungeon/FaultHandling: an actor that
// fails suspends itself and its children and puts Failed on its parent's
// system queue (handleInvokeFailure); the parent decides in its own run
// (handleFailure, OneForOneStrategy / AllForOneStrategy.processFailure):
// Recreate for a restart, Terminate for a stop, or its own failure when the
// decider fails (escalation). Suspend and Resume carry the recursive suspend
// (faultSuspend, faultResume); Recreate runs the restart (faultRecreate,
// finishRecreate, which recreates the children it keeps) or, without an
// instance, the retried start (faultCreate). A run keeps a system message
// aside while the actor is suspended (Failed) or waits for children in
// Creation or Recreation (Recreate, Suspend, Resume, Failed; an actor that
// waits in Termination is only suspended, #348), and takes them up again, before the
// rest of its queue, once the actor leaves that state (ActorCell.systemInvoke,
// shouldStash, StashWhenFailed, StashWhenWaitingForChildren).
//
// One step of an actor's run handles one system message (runSys) or one
// normal message (receive). Steps of different actors interleave freely, as
// threads of a pool would. How one mailbox is scheduled, and that a run
// handles every waiting system message before the next normal message, is
// mailbox_scheduling.qnt; here a normal message is taken only while the
// system queue is empty and the mailbox is not suspended, which is what the
// mailbox gives.
//
// The tree has fixed slots: the guardian (ROOT, no mailbox: the executor
// handles its children's notices and failures at once) holds p; p holds c1
// and c2; c1 holds g. ROOT is the /user guardian (#335): a failure of its
// own (its decider fails, or /user is sent Kill or PoisonPill) stops it, so
// every actor below stops and no top-level actor starts any more; the
// system ends once they have gone (LocalActorRefProvider's
// rootGuardianStrategy, ActorRefProvider.scala:525-529, and the chain of
// init, :620-627). ROOT may instead stand for a function reference parent
// (fnRoot: init chooses it, and a run takes rootIsAFunctionRef), whose
// failing decider resumes a child with an instance and leaves a child whose
// start failed as it is (stage 4a's rule, which #335 keeps for function
// references only). A slot is one name, and a later incarnation reuses it
// once the name is free again. p watches c1, and an outside watcher watches
// every actor. p's strategy is one-for-one or all-for-one (`afo`, chosen at
// the start); the others are one-for-one.
//
// The modes other than Fixed are the mistakes the design avoids. Stage 4a:
//   CloseWithChildren      : Terminate closes the mailbox without waiting for
//                            the children (T1).
//   NotifyBeforePostStop   : the watchers learn of the stop when Terminate
//                            arrives, before postStop and the close (T2, T3).
//   WatchersFirst          : finishTerminate tells the watchers before the
//                            parent (T4: a parent that also watches must
//                            handle the child's end before its Terminated).
//   EarlyNameRelease       : the name is freed when Terminate arrives, while
//                            the actor still waits for its own children.
//   SyncStop               : the executor stops an actor outside its run, as
//                            stage 3 did, before its Create has been handled.
//   KeepWatching           : a terminating actor keeps watching (T1's unwatch
//                            is missing), so a Terminated reaches an actor
//                            that is stopping.
//   NoCreationWait         : a retried start creates the instance while the
//                            children of the failed attempt are still there.
//   NoRecreationWait       : postRestart runs before the children that
//                            preRestart stopped have gone.
//   NoTerminateToChildren  : Terminate waits for children it never asked to
//                            stop.
//   NotifyTwice            : finishTerminate tells the parent and the watchers
//                            at once and then the watchers again.
//   KeepSuspended          : finishRecreate does not undo the suspend of the
//                            failure, so a restarted actor stays suspended.
// Stage 4b:
//   NoSuspendChildren      : a failure suspends only the actor that failed
//                            (stages 3 and 4a), so its children go on
//                            receiving before the decision.
//   NoStashWhenFailed      : a suspended parent decides a child's Failed at
//                            once, even without an instance.
//   NoStashWhileWaiting    : an actor that waits for children handles
//                            Recreate and the rest at once, so a second
//                            restart begins inside the one under way.
//   DropRecreateWhileWaiting: a Recreate that reaches an actor waiting for
//                            children is dropped (stage 4a skips that
//                            restart), while the Suspend before it is kept.
//   IgnoreUndecidedRecreate: a Recreate that reaches an actor whose failed
//                            start has not been decided yet does nothing
//                            (stage 4a's guard on the second Create).
//   NoSurvivorRecreate     : finishRecreate restarts none of the children it
//                            keeps (stage 4a does so only after a Kill), so a
//                            child whose start failed stays without an
//                            instance after its parent's restart (#69 before
//                            #84).
//   NoChildCheck           : a parent decides a Failed without checking that
//                            the child is the incarnation it holds.
//   NoSuspendInheritance   : a child created under a suspended parent does
//                            not get the parent's suspend count as Suspends
//                            (Pekko's Children.makeChild does).
//   ResumeWithoutCause     : faultResume resumes every child without the
//                            cause, the perpetrator too, so the perpetrator
//                            keeps its failure (resumeChildren passes it on).
//   NoSuspendFirst         : all-for-one sends Recreate to the siblings that
//                            did not fail without a Suspend before it.
//   SuspendThePerpetrator  : handleInvokeFailure suspends every child, the
//                            one whose failure it escalates too (exceptFor).
//   StopAtTheTail          : a failed postRestart queues its own Terminate;
//                            even correct replay cannot authorize that Stop.
//   DirectPostRestartStop  : a failed postRestart handles its own Terminate.
//   InterruptRestartReplay : a new supervisor Stop overtakes the current
//                            systemInvoke's detached prefix.
//   PostRestartStopsOnlyFailedChild : a postRestart Stop misses the siblings
//                            covered by the all-for-one strategy.
//   HandleRecreateUnderCreation : a Recreate that reaches an actor waiting for
//                            children runs at once instead of being kept aside
//                            (an actor waiting in Creation included), so the
//                            retried start begins inside the one under way.
//   MarkAnyStop            : every stop marks the stopped actor in its
//                            parent's toDie, whoever asks for it
//                            (Executor::stop before #347: system.stop, an
//                            actor that stops itself, a stop by another
//                            actor), so a restart that keeps its children
//                            waits for a child its parent never stopped.
//   UnmarkedStopDecision   : the Stop of a decision sends Terminate but leaves
//                            the parent's toDie as it is (this model before
//                            #347, and a stop that reads the parent from the
//                            running frame, which the run of a Failed is not
//                            inside), so a restart that keeps its children
//                            runs postRestart before the child its parent
//                            stopped has gone.
//   StashWhileTerminating  : an actor that waits for its children in
//                            Termination counts as waiting for children
//                            (state 2), so it keeps Recreate, Suspend and
//                            Resume aside and drops them as it closes (main
//                            before #348). Pekko's WaitingForChildren is
//                            Creation and Recreation only
//                            (dungeon/ChildrenContainer.scala:55-60), so an
//                            actor in Termination is only suspended (state 1)
//                            and a Recreate reaches faultRecreate.
//   RestartWhileTerminating: faultRecreate has no branch for an actor that is
//                            not normal, so a Recreate that reaches an actor
//                            with an instance while it stops restarts it
//                            (#348 without the faultResume of
//                            dungeon/FaultHandling.scala:115-117).
//   NoRestopWhileTerminating: an actor that already stops does nothing on
//                            a second Terminate (main before #348), so an
//                            actor whose stop a retried start undid stays
//                            open after its parent is stopped again. Pekko's
//                            terminate asks every child to stop each time
//                            (dungeon/FaultHandling.scala:188).
//   GuardianIgnoresFailure : the guardian's own failure changes nothing
//                            (main before #335): a failing decider resumes
//                            the child or leaves its failed start, and Kill
//                            or PoisonPill to /user is only unhandled.
//   GuardianKeepsSpawning  : a top-level actor still starts after the
//                            guardian has gone down.
//   DecideUnderADownGuardian: the guardian decides a top-level actor's
//                            failure while it is down (Pekko's /user is
//                            suspended and keeps the Failed aside,
//                            ActorCell.scala:501-519), so a failing decider
//                            takes the guardian down a second time.
//   UntoldEscalation       : the `tell_parent = false` of c6a52e7 (#319).
//                            p, a top-level actor (a cell without a parent
//                            cell), decides a child's own failure under
//                            one-for-one; the decider that fails is the one
//                            the child applies to its own children, and p
//                            tells nobody, so it waits for an answer that
//                            never comes. Pekko decides with the parent's
//                            strategy only and tells the parent of every
//                            failure (dungeon/FaultHandling.scala:313-314,
//                            226-234). See handleFailed for what the model
//                            reads as that decider.
//   PreRestartPanicAborts  : a preRestart that panics (under the catcher) ends
//                            the restart: neither the wait for the children
//                            nor finishRecreate follows, so the actor stays
//                            suspended (#336; Pekko publishes
//                            PreRestartException and goes on,
//                            dungeon/FaultHandling.scala:104-114).
//   PreRestartPanicFatal   : a preRestart that panics sets FailedFatally,
//                            which Pekko sets only when finishRecreate fails
//                            (dungeon/FaultHandling.scala:299).
//   IgnoreStaleFailedEnvelope : handleChildTerminated hook failure ignores the
//                            stale Failed envelope left in currentMessage and
//                            records self as perpetrator while suspending all
//                            children (fraktor before #482).
//   NoSetFailedOnTerminate : entering WTermination does not call setFailed(self)
//                            (fraktor before #486; Pekko FaultHandling.scala:205).
//   ResumeSiblings         : the decider's Resume resumes, with the cause,
//                            every child of the deciding actor, not only the
//                            one that failed. Pekko's handleFailure answers
//                            Resume with resumeChild on the failed child alone,
//                            under all-for-one too, and warns never to resume
//                            another child: suspend and resume go in pairs
//                            (actor/FaultHandling.scala:365-389, 429-435).
//                            A sibling whose own failure waits for the
//                            decision is woken before it.
//   CreationOrderChildren  : handleInvokeFailure's and faultSuspend's
//                            Suspend, faultResume's Resume and
//                            finishRecreate's Recreate go to the children in
//                            the order they were created (fraktor before
//                            #1222). Pekko walks the children in a TreeMap
//                            keyed by name (dungeon/ChildrenContainer.scala:
//                            120-138; dungeon/Children.scala:209-222;
//                            dungeon/FaultHandling.scala:279-293).
//   CreationOrderTerminate : terminate's and faultCreate's Terminate go to
//                            the children in the order they were created
//                            (fraktor before #1230). Pekko's
//                            children.foreach(stop) walks them by name
//                            (dungeon/FaultHandling.scala:166, 188).
//
// A run of a system message that throws (#1278, the design of #1265:
// docs/design/issue-1265-qnt-lock-reentry-panic.md) is split at the throw.
// faultRecreate's assert (dungeon/FaultHandling.scala:113) fails after
// preRestart and clearActorFields: runSysWith leaves the actor's run
// unwinding (`w.unwinding`), and `unwind` is systemInvoke's catch
// (ActorCell.scala:542-543), which runs handleInvokeFailure, so the parent
// learns of the actor's own failure. fraktor before #1150 is two bug actions
// that `step` does not take: assertBugGoesOnRestarting (the release build,
// without the check, goes on to finishRecreate) and unwindBugEndsTheProcess
// (the debug build's debug_assert! panic reached FatalOnUnwind, which ended
// the process, so no parent learnt of the failure).
//
// CI runs 20 steps (scripts/quint-check-specs.sh), which do not reach every
// deep state (a Recreate kept aside while an actor waits for its restart's
// children, a child created under a parent that waits); the runs below pin
// those states and the mistakes about them on every check. For deeper runs:
//   quint run --invariant=invariant --max-steps=40 --max-samples=50000 \
//     crates/fraktor-actor/specs/actor_termination.qnt
module actor_termination {
  pure val ROOT = "root"
  pure val ACTORS = Set("p", "c1", "c2", "g")
  pure val PARENT_OF = Map("p" -> ROOT, "c1" -> "p", "c2" -> "p", "g" -> "c1")
  // p watches c1.
  pure val WATCHER = "p"
  pure val WATCHED = "c1"
  // The actors above each actor, the guardian left out.
  pure val ANCESTORS = Map("p" -> Set(), "c1" -> Set("p"), "c2" -> Set("p"), "g" -> Set("c1", "p"))
  // The actor whose strategy may be all-for-one.
  pure val AFO_PARENT = "p"
  pure val SPAWNS = 6
  pure val STOPS = 2
  pure val FAILS = 3
  pure val MESSAGES = 2
  pure val RESTARTS = 3

  type Mode = Fixed | CloseWithChildren | NotifyBeforePostStop | WatchersFirst | EarlyNameRelease | SyncStop
    | KeepWatching | NoCreationWait | NoRecreationWait | NoTerminateToChildren | NotifyTwice | KeepSuspended
    | NoSuspendChildren | NoStashWhenFailed | NoStashWhileWaiting | DropRecreateWhileWaiting
    | IgnoreUndecidedRecreate | NoSurvivorRecreate | NoChildCheck | NoSuspendInheritance | ResumeWithoutCause
    | NoSuspendFirst | SuspendThePerpetrator | StopAtTheTail | DirectPostRestartStop | InterruptRestartReplay | PostRestartStopsOnlyFailedChild | HandleRecreateUnderCreation | UntoldEscalation
    | PreRestartPanicAborts | PreRestartPanicFatal
    | GuardianIgnoresFailure | GuardianKeepsSpawning | DecideUnderADownGuardian | MarkAnyStop | UnmarkedStopDecision
    | StashWhileTerminating | RestartWhileTerminating | NoRestopWhileTerminating
    | IgnoreStaleFailedEnvelope | NoSetFailedOnTerminate | ResumeSiblings | CreationOrderChildren
    | CreationOrderTerminate
    | SpawnWhileTerminating | PostStopFailureUnlogged | PostStopFailureAbortsTerminate

  // Free: no incarnation holds the name. Unborn: Create waits. StartFailed:
  // Create failed and the actor has no instance. Closed: finishTerminate ran;
  // the name stays taken until the parent has handled the child's notice.
  type Phase = Free | Unborn | Alive | StartFailed | Closed
  // What the actor waits for its children for (Pekko's SuspendReason).
  type Wait = WNone | WCreation | WRecreation | WTermination
  type Ref = { name: str, inc: int }
  // Pekko's Failed(child, cause, uid); each restart keeps the same uid.
  // NonExceptionFailure is a cause that is not an Exception (the
  // AssertionError of faultRecreate, dungeon/FaultHandling.scala:113), which
  // defaultDecider does not match (actor/FaultHandling.scala:218-223).
  type FailureKind = StartFailure | ReceiveFailure | PostRestartFailure | NonExceptionFailure
  type Fail = { ref: Ref, kind: FailureKind }
  // Resume(true) is Pekko's Resume(causedByFailure) with a cause.
  type Sys = Create | Terminate | SelfStopAfterRestart | SupervisorStop(str)
    | Resume(bool) | Suspend | Recreate | Failed(Fail) | ChildTerm(Ref)
  type Msg = Plain | TermOf(Ref)
  // DResume is the decider's Resume: handleFailure resumes the failed child
  // with the cause (resumeChild, actor/FaultHandling.scala:373-376, 434-435),
  // before processFailure, so it takes no restart permission and is the same
  // under one-for-one and all-for-one.
  type Directive = DRestart | DStop | DEscalate | DDefault | DResume
  // The notice finishTerminate has still to send, after the first one.
  type Notice = NNone | NWatchers | NParent

  type Actor = {
    phase: Phase,
    inc: int,
    // An instance of the behaviour exists (Pekko's `actor != null`).
    inst: bool,
    instance: int,
    finalStopInstance: int,
    preRestarts: int,
    handledCreate: bool,
    // The names this actor holds for its children (Pekko's ChildrenContainer).
    children: Set[str],
    toDie: Set[str],
    wait: Wait,
    sys: List[Sys],
    // The system messages a run kept aside (Pekko's sysMsgStash).
    stash: List[Sys],
    // Prefix detached by the current systemInvoke. Other actors may send
    // messages, but new arrivals stay behind this prefix.
    replay: int,
    queue: List[Msg],
    suspend: int,
    // Pekko's _failed: "" when the actor has no failure its parent has not
    // answered yet; else the perpetrator (itself, or the child whose failure
    // it escalated).
    failed: str,
    // Pekko's currentMessage when it still holds Envelope(Failed(_, _, _), child, system)
    // after handleFailure (ActorCell.scala:450, FaultHandling.scala:306); "" otherwise.
    staleFailed: str,
    staleFailedInc: int,
    // True when faultResume(byFailure = true) cleared _failed while waiting in WTermination.
    resumedWhileTerminating: bool,
    // Stage 4a's mark that the parent decided a failed start; only
    // IgnoreUndecidedRecreate reads it.
    startDecided: bool,
    // How many times postStop ran for this incarnation.
    postStops: int,
    // How many restarts of this incarnation finished (postRestart ran).
    restarts: int,
    pending: Notice,
    // Restarts of this actor under way: from preRestart until postRestart
    // (the frame of the old behaviour lives that long).
    restarting: int,
    // FailedFatally survives a successful retry. It suppresses preRestart,
    // leaving final postStop and the parent's choice independent.
    fatal: bool,
    // How many stops of this incarnation a retried start undid: faultCreate
    // ran while the actor waited in Termination and put Creation in its place
    // (dungeon/Children.scala:181-187 overwrites the reason). Each leaves the
    // suspend of its terminate (dungeon/FaultHandling.scala:203), which
    // finishCreate's one resume (:172) does not undo (#348).
    undone: int,
    // Ghost: this actor or one above it handled a Terminate after the last
    // stop of this actor that a retried start undid (#348). Pekko's terminate
    // asks every child to stop each time (dungeon/FaultHandling.scala:188),
    // so such a stop reaches the actor created again and it ends.
    stoppedSinceUndo: bool,
    // When this incarnation was spawned: the spawns made before it.
    created: int,
  }

  type Ghost = {
    receivedWithoutInstance: bool,
    receivedWhileWaiting: bool,
    termBeforeChildTerm: bool,
    terminatedToAStoppingWatcher: bool,
    createdWithStaleChildren: bool,
    restartedWhileDying: bool,
    // A child received a normal message while its parent had a failure that
    // its own parent had not answered yet.
    receivedUnderAFailedParent: bool,
    receivedUnderAFailedParentUnexpected: bool,
    // A parent decided a child's Failed while it had no instance.
    decidedWithoutInstance: bool,
    // A Recreate reached an actor that was not suspended.
    recreateReachedUnsuspended: bool,
    recreateReachedUnsuspendedUnexpected: bool,
    // The incarnations whose run of a system message threw (#1278), until
    // the parent's answer (a Recreate, a Resume with the cause, a Terminate
    // or the stop of a decision) reaches them.
    thrown: Set[Ref],
    // The second half of a restart (finishRecreate, or the wait for the
    // children before it) or a retried start (faultCreate) ran on an actor
    // that was not suspended, past Pekko's asserts
    // (dungeon/FaultHandling.scala:113, :158).
    recreatedUnsuspended: bool,
    // Child incarnations skipped from Suspend in handleChildTerminated because
    // a stale Failed envelope was still in the parent's currentMessage (#490).
    staleFailedSkipped: Set[Ref],
    invalidPostRestartStop: bool,
    interruptedReplay: bool,
    incompletePostRestartStop: bool,
    preRestartPanicSetFatal: bool,
    postRestartDecisions: int,
    // The deepest restart seen: 1 plus the restarts of the same actor that
    // were under way when it began.
    deepestRestart: int,
    // The incarnations a parent asked to stop itself (Pekko's Children.stop,
    // which puts the child in the parent's toDie: Terminate, faultCreate, a
    // preRestart that stops the children, the Stop of a decision).
    asked: Set[Ref],
    // A restart that keeps its children waited for a child its parent did
    // not ask to stop.
    restartWaitedForAnUnaskedChild: bool,
    // postRestart ran while a child its parent asked to stop was still held.
    restartedBeforeAnAskedChildEnded: bool,
    // A restart began on an actor that waited in Termination (#348: Pekko's
    // faultRecreate runs faultResume for an actor that is not normal).
    restartedWhileTerminating: bool,
    lostChildTerm: int,
    // How many times the /user guardian went down, and whether it decided
    // a failure while it was down (#335).
    guardianDowns: int,
    decidedUnderADownGuardian: bool,
    sysDead: int,
    deadLettered: int,
    // The idle children each send that reaches two or more idle children of
    // one parent goes to (a Suspend, a Resume, a Recreate or a Terminate),
    // in the order it sends to them.
    childSends: List[List[str]],
    // #1542: SupervisorMiscSpec L143 (child spawn while parent terminates)
    // and ActorLifeCycleSpec L132 (postStop failure Error log & completion).
    spawnedWhileTerminating: bool,
    postStopFailures: int,
    postStopErrorsLogged: int,
    postStopFailureLeftOpen: bool,
  }

  type Budget = { spawns: int, stops: int, fails: int, messages: int, restarts: int }

  // notices: the Terminated each incarnation's watchers were sent; parentNotices:
  // the ChildTerminated its parent was sent (or, under the guardian, the
  // release of its name). Both count, so a notice sent twice shows.
  // fnRoot: ROOT is a function reference parent instead of the /user
  // guardian. guardianDown: the /user guardian failed or was stopped
  // (Pekko's /user is terminating; the executor's mark that /user stops).
  type World = {
    actors: str -> Actor, rootChildren: Set[str], notices: Ref -> int, parentNotices: Ref -> int, afo: bool,
    fnRoot: bool, guardianDown: bool,
    // The actor whose run of a system message threw and unwinds, or "" (#1278).
    unwinding: str,
    g: Ghost, b: Budget,
  }

  var mode: Mode
  var w: World

  // ---- helpers -----------------------------------------------------------

  pure def fresh(inc: int): Actor = {
    phase: Free, inc: inc, inst: false, instance: 0, finalStopInstance: 0, preRestarts: 0, handledCreate: false, children: Set(), toDie: Set(), wait: WNone,
    sys: [], stash: [], replay: 0, queue: [], suspend: 0, failed: "", staleFailed: "", staleFailedInc: 0, resumedWhileTerminating: false,
    startDecided: false, postStops: 0, restarts: 0,
    pending: NNone, restarting: 0, fatal: false, undone: 0, stoppedSinceUndo: false, created: 0,
  }

  pure def act(x: World, n: str): Actor = x.actors.get(n)
  pure def updA(x: World, n: str, f: (Actor) => Actor): World = { ...x, actors: x.actors.set(n, f(x.actors.get(n))) }
  pure def isOpen(x: World, n: str): bool = Set(Unborn, Alive, StartFailed).contains(act(x, n).phase)
  pure def refOf(x: World, n: str): Ref = { name: n, inc: act(x, n).inc }
  pure def childrenOf(x: World, q: str): Set[str] = if (q == ROOT) x.rootChildren else act(x, q).children
  pure def setChildren(x: World, q: str, cs: Set[str]): World =
    if (q == ROOT) { ...x, rootChildren: cs } else updA(x, q, a => { ...a, children: cs })
  pure def less(n: int): int = if (n > 0) n - 1 else 0
  pure def max(a: int, b: int): int = if (a > b) a else b
  pure def bump(m: Ref -> int, r: Ref): Ref -> int = m.put(r, if (m.keys().contains(r)) m.get(r) + 1 else 1)
  pure def isAllForOne(x: World, n: str): bool = n == AFO_PARENT and x.afo
  pure def skippedByStaleFailed(x: World, n: str): bool =
    x.g.staleFailedSkipped.contains(refOf(x, n))
      or ANCESTORS.get(n).exists(anc => x.g.staleFailedSkipped.contains(refOf(x, anc)))

  // Pekko's systemInvoke states: 0 DefaultState, 1 SuspendedState,
  // 2 SuspendedWaitForChildrenState (ActorCell.scala:501-504). Only Creation
  // and Recreation are WaitingForChildren (dungeon/ChildrenContainer.scala:58-59,
  // dungeon/Children.scala:203-206), so an actor that waits in Termination is
  // in state 1 (#348); StashWhileTerminating puts it in state 2.
  pure def stateOf(md: Mode, a: Actor): int =
    if (a.wait == WCreation or a.wait == WRecreation or (md == StashWhileTerminating and a.wait == WTermination)) 2
    else if (a.suspend > 0) 1
    else 0

  pure def isFailed(m: Sys): bool = match m {
    | Failed(_) => true
    | _ => false
  }

  // StashWhenWaitingForChildren: Recreate, Suspend, Resume and Failed.
  pure def waitsForChildren(m: Sys): bool = match m {
    | Recreate => true
    | Suspend => true
    | Resume(_) => true
    | Failed(_) => true
    | _ => false
  }

  pure def shouldStash(md: Mode, m: Sys, state: int): bool =
    if (state == 1) md != NoStashWhenFailed and isFailed(m)
    else if (state == 2)
      md != NoStashWhileWaiting and waitsForChildren(m)
        and not(md == HandleRecreateUnderCreation and m == Recreate)
    else false

  // systemEnqueue: a closed mailbox hands the message to dead letters.
  pure def sendSys(x: World, n: str, m: Sys): World =
    if (isOpen(x, n)) updA(x, n, a => { ...a, sys: a.sys.append(m) })
    else { ...x, g: { ...x.g, sysDead: x.g.sysDead + 1 } }

  pure def sendTo(x: World, targets: Set[str], m: Sys): World = targets.fold(x, (acc, c) => sendSys(acc, c, m))
  pure def sendTerminateTo(x: World, targets: Set[str]): World = sendTo(x, targets, Terminate)

  // The children of one parent ordered as Pekko's TreeMap walks them, by
  // name, or by their spawn when `byCreation` holds.
  pure val NAME_RANK = Map("c1" -> 0, "c2" -> 1, "g" -> 2, "p" -> 3)
  pure def childOrder(byCreation: bool, x: World, c: str): int =
    if (byCreation) act(x, c).created else NAME_RANK.get(c)
  pure def inChildOrder(byCreation: bool, x: World, targets: Set[str]): List[str] =
    range(0, targets.size()).foldl([], (acc, i) => targets.filter(c =>
      targets.filter(o => childOrder(byCreation, x, o) < childOrder(byCreation, x, c)).size() == i)
        .fold(acc, (l, c) => l.append(c)))
  // Sends `m(c)` to each of `targets` in the order of the children, and
  // records the order of the idle ones when there are more than one. CreationOrderChildren
  // orders the Suspend, Resume and Recreate by the spawn.
  pure def sendToChildren(md: Mode, x: World, targets: Set[str], m: (str) => Sys): World =
    sendInChildOrder(md == CreationOrderChildren, x, targets, m)
  // The Terminate of terminate and faultCreate (children.foreach(stop));
  // CreationOrderTerminate orders it by the spawn.
  pure def terminateChildren(md: Mode, x: World, targets: Set[str]): World =
    sendInChildOrder(md == CreationOrderTerminate, x, targets, _ => Terminate)
  pure def sendInChildOrder(byCreation: bool, x: World, targets: Set[str], m: (str) => Sys): World = {
    val order = inChildOrder(byCreation, x, targets)
    // Only a child with nothing pending shows the order: the send reserves
    // the run of its mailbox.
    val idle = order.select(c => isOpen(x, c) and act(x, c).sys == [] and act(x, c).queue == [])
    val x1 = order.foldl(x, (acc, c) => sendSys(acc, c, m(c)))
    if (idle.length() > 1) { ...x1, g: { ...x1.g, childSends: x1.g.childSends.append(idle) } } else x1
  }
  // The ghost's record that a parent stopped `targets` itself.
  pure def recordAsked(x: World, targets: Set[str]): World =
    { ...x, g: { ...x.g, asked: x.g.asked.union(targets.map(c => refOf(x, c))) } }

  // The parent forgets the child (removeChildAndGetStateChange): the name is free.
  pure def releaseName(x: World, c: str): World = {
    val q = PARENT_OF.get(c)
    val x1 = setChildren(x, q, childrenOf(x, q).exclude(Set(c)))
    if (act(x1, c).phase == Closed) updA(x1, c, a => { ...a, phase: Free }) else x1
  }

  pure def tellParent(x: World, n: str): World = {
    val q = PARENT_OF.get(n)
    val x0 = { ...x, parentNotices: bump(x.parentNotices, refOf(x, n)) }
    if (q == ROOT) releaseName(x0, n)
    else if (isOpen(x0, q)) updA(x0, q, a => { ...a, sys: a.sys.append(ChildTerm(refOf(x0, n))) })
    else { ...x0, g: { ...x0.g, lostChildTerm: x0.g.lostChildTerm + 1 } }
  }

  pure def tellWatchers(md: Mode, x: World, n: str): World = {
    val x1 = { ...x, notices: bump(x.notices, refOf(x, n)) }
    val p = act(x1, WATCHER)
    if (n == WATCHED and isOpen(x1, WATCHER) and (p.wait != WTermination or md == KeepWatching))
      updA({ ...x1, g: { ...x1.g, terminatedToAStoppingWatcher: x1.g.terminatedToAStoppingWatcher or p.wait == WTermination } },
        WATCHER, a => { ...a, queue: a.queue.append(TermOf(refOf(x1, n))) })
    else x1
  }

  // finishTerminate: postStop (when there is an instance), close (what the
  // mailbox held, and what the run kept aside, goes to dead letters), then
  // the parent and the watchers. The second notice is a step of its own
  // (tellRest), so another thread may run the parent in between.
  // #1542 (ActorLifeCycleSpec.scala:132, dungeon/FaultHandling.scala:254-257):
  // when aroundPostStop throws (postStopOk == false), Pekko catches it, logs
  // an Error event, and still completes finishTerminate.
  pure def finishTerminateWith(md: Mode, x: World, n: str, postStopOk: bool): World = {
    val a = act(x, n)
    val postStopThrew = a.inst and not(postStopOk)
    val failInc = if (postStopThrew) 1 else 0
    val logInc = if (postStopThrew and md != PostStopFailureUnlogged) 1 else 0
    if (postStopThrew and md == PostStopFailureAbortsTerminate) {
      val aborted = { ...a, postStops: a.postStops + 1 }
      {
        ...updA(x, n, _ => aborted),
        g: {
          ...x.g,
          postStopFailures: x.g.postStopFailures + failInc,
          postStopErrorsLogged: x.g.postStopErrorsLogged + logInc,
          postStopFailureLeftOpen: true,
        },
      }
    } else {
      val closed = {
        ...a, phase: Closed, inst: false, postStops: a.postStops + (if (a.inst) 1 else 0), finalStopInstance: if (a.inst) a.instance else 0, queue: [],
        sys: [], stash: [], replay: 0,
        toDie: Set(), wait: WNone, failed: "", staleFailed: "", staleFailedInc: 0, resumedWhileTerminating: false,
        pending: if (md == WatchersFirst) NParent else NWatchers,
      }
      val x1 = {
        ...updA(x, n, _ => closed),
        g: {
          ...x.g,
          deadLettered: x.g.deadLettered + a.queue.length(),
          sysDead: x.g.sysDead + a.sys.length() + a.stash.length(),
          postStopFailures: x.g.postStopFailures + failInc,
          postStopErrorsLogged: x.g.postStopErrorsLogged + logInc,
        },
      }
      if (md == WatchersFirst) tellWatchers(md, x1, n)
      else if (md == NotifyTwice) tellWatchers(md, tellParent(x1, n), n)
      else tellParent(x1, n)
    }
  }

  pure def finishTerminate(md: Mode, x: World, n: str): World =
    finishTerminateWith(md, x, n, true)

  // The /user guardian goes down (Pekko: the root guardian's Stop of /user,
  // or a stop of /user): every top-level actor is told to stop, and from now
  // on none starts. The system ends once they have gone, which the model
  // leaves out (it ends with every actor closed).
  pure def stopGuardian(md: Mode, x: World): World = {
    val x1 = { ...x, guardianDown: true, g: { ...x.g, guardianDowns: x.g.guardianDowns + 1 } }
    if (md == GuardianIgnoresFailure) x1 else sendTerminateTo(x1, x1.rootChildren)
  }

  // The executor decides at once for a child of the guardian, which has no
  // mailbox: Restart (while the budget lasts) or Stop, by the guardian's
  // strategy. A failing decider is the guardian's own failure (Pekko's
  // Escalate from /user, ActorSystemSpec.scala:376-392), and the guardian
  // goes down. Under a function reference parent, the failing decider
  // resumes a child that has an instance and leaves a child whose start
  // failed as it is (stage 4a's rule), as GuardianIgnoresFailure does for
  // the guardian.
  //
  // Once the guardian is down, it decides nothing more: Pekko's /user is
  // suspended (its own failure and its terminate, dungeon/FaultHandling.scala
  // :203, :218), keeps the Failed aside (ActorCell.scala:501-519,
  // SystemMessage.scala:274-277) and drops it when it closes. The failed
  // top-level actor stays suspended until its Terminate closes it.
  // defaultDecider (actor/FaultHandling.scala:218-223) and escalateDefault
  // (:308, :371) for a cause it does not match.
  pure def effectiveDirective(kind: FailureKind, d: Directive): Directive =
    if (d != DDefault) d
    else if (kind == ReceiveFailure) DRestart
    else if (kind == NonExceptionFailure) DEscalate
    else DStop

  pure def supervisionStop(md: Mode, x: World, n: str, parent: str, kind: FailureKind): World =
    if (kind != PostRestartFailure) sendSys(x, n, Terminate)
    else if (md == InterruptRestartReplay and act(x, n).replay > 0)
      updA(x, n, a => { ...a, sys: [SupervisorStop(parent)].concat(a.sys) })
    else sendSys(x, n, SupervisorStop(parent))

  pure def rootDecide(md: Mode, x: World, n: str, kind: FailureKind, rd: Directive): World =
    if (x.guardianDown and not(x.fnRoot) and md != GuardianIgnoresFailure and md != DecideUnderADownGuardian) x
    else rootDecideNow(md, if (x.guardianDown and not(x.fnRoot)) { ...x, g: { ...x.g, decidedUnderADownGuardian: true } } else x,
      n, kind, rd)

  pure def rootDecideNow(md: Mode, x0: World, n: str, kind: FailureKind, rd: Directive): World = {
    val x = if (kind == PostRestartFailure) { ...x0, g: { ...x0.g, postRestartDecisions: x0.g.postRestartDecisions + 1 } } else x0
    match effectiveDirective(kind, rd) {
    | DRestart =>
      if (x.b.restarts > 0) sendSys({ ...x, b: { ...x.b, restarts: x.b.restarts - 1 } }, n, Recreate)
      else supervisionStop(md, x, n, ROOT, kind)
    | DStop => supervisionStop(md, x, n, ROOT, kind)
    | DResume => sendSys(x, n, Resume(true))
    | DDefault => x
    | DEscalate =>
      if (x.fnRoot or md == GuardianIgnoresFailure) {
        val x1 = if (x.fnRoot) x else { ...x, guardianDown: true, g: { ...x.g, guardianDowns: x.g.guardianDowns + 1 } }
        if (not(act(x1, n).inst)) x1 else sendSys(x1, n, Resume(true))
      } else stopGuardian(md, x)
    }
  }

  // handleInvokeFailure (Pekko dungeon/FaultHandling.scala:215-245): suspend
  // the actor and its children (all but the child named by currentMessage when
  // it holds a Failed envelope and !isFailed), remember the perpetrator unless
  // a failure is already outstanding, and tell the parent. `told` is false only
  // for UntoldEscalation's mistake, and only an actor without a parent cell
  // (a child of the guardian) leaves its failure untold.
  pure def failActor(md: Mode, x: World, n: str, start: bool, rd: Directive, told: bool, fromHandleFailure: bool): World =
    failActorWith(md, x, n, if (start) StartFailure else ReceiveFailure, rd, told, fromHandleFailure)

  pure def failActorWith(md: Mode, x: World, n: str, kind: FailureKind, rd: Directive, told: bool,
      fromHandleFailure: bool): World = {
    val a = act(x, n)
    val isFailedNow = a.failed != ""
    val staleMatches = if (a.children.contains(a.staleFailed)) act(x, a.staleFailed).inc == a.staleFailedInc else false
    val useStale = not(isFailedNow) and staleMatches and (fromHandleFailure or md != IgnoreStaleFailedEnvelope)
    val perp = if (useStale) a.staleFailed else n
    val skip = if (useStale and md != SuspendThePerpetrator) Set(a.staleFailed) else Set()
    val skippedByStale = not(fromHandleFailure) and useStale and md != SuspendThePerpetrator
    val x0 = if (skippedByStale)
      { ...x, g: { ...x.g, staleFailedSkipped: x.g.staleFailedSkipped.union(Set(refOf(x, a.staleFailed))) } }
      else x
    val x1 = updA(x0, n, y => { ...y, suspend: y.suspend + 1, failed: if (not(isFailedNow) and not(a.fatal)) perp else y.failed })
    val x2 = if (md == NoSuspendChildren) x1 else sendToChildren(md, x1, a.children.exclude(skip), _ => Suspend)
    tellFailure(md, x2, n, kind, rd, told)
  }

  pure def tellFailure(md: Mode, x: World, n: str, kind: FailureKind, rd: Directive, told: bool): World = {
    val q = PARENT_OF.get(n)
    if (q == ROOT) (if (told) rootDecide(md, x, n, kind, rd) else x)
    else sendSys(x, q, Failed({ ref: refOf(x, n), kind: kind }))
  }

  // ActorCell.create: build the instance and run preStart; a failure is
  // handleInvokeFailure on the actor itself.
  pure def create(md: Mode, x: World, n: str, ok: bool, rd: Directive): World =
    if (not(ok) and x.b.fails > 0)
      failActor(md, updA({ ...x, b: { ...x.b, fails: x.b.fails - 1 } }, n, y => {
        ...y, phase: StartFailed, inst: false, handledCreate: true,
      }), n, true, rd, true, false)
    else updA(x, n, y => { ...y, phase: Alive, inst: true, instance: y.instance + 1, handledCreate: true })

  // finishCreate: undo the suspend of the failed start, clear the failure,
  // and create again.
  pure def finishCreate(md: Mode, x: World, n: str, ok: bool, rd: Directive): World = {
    val a = act(x, n)
    val x1 = { ...x, g: { ...x.g, createdWithStaleChildren: x.g.createdWithStaleChildren or a.children.size() > 0 } }
    create(md, updA(x1, n, y => { ...y, suspend: less(y.suspend), failed: "", wait: WNone, startDecided: false }), n, ok, rd)
  }

  // faultCreate: stop the children of the failed attempt and wait for them
  // (Creation), or create again at once.
  pure def faultCreate(md: Mode, x: World, n: str, ok: bool, rd: Directive): World = {
    val a = act(x, n)
    val x1 = updA({ ...x, g: { ...x.g, recreatedUnsuspended: x.g.recreatedUnsuspended or a.suspend == 0 } },
      n, y => { ...y, resumedWhileTerminating: false })
    // An actor that waits in Termination always holds a child (it closes once
    // the last has gone), so the Creation takes the place of the Termination.
    val undo = if (a.wait == WTermination) 1 else 0
    // A new undo leaves this actor and the ones above it waiting on, until
    // a stop comes after it (the ghost stoppedSinceUndo starts again).
    val x2 = if (undo == 1) ACTORS.filter(c => c == n or ANCESTORS.get(n).contains(c)).fold(x1, (acc, c) =>
      updA(acc, c, y => { ...y, stoppedSinceUndo: false })) else x1
    if (a.children.size() > 0 and md != NoCreationWait)
      updA(recordAsked(terminateChildren(md, x2, a.children), a.children), n, y => {
        ...y, toDie: y.children, wait: WCreation, undone: y.undone + undo,
      })
    else finishCreate(md, x1, n, ok, rd)
  }

  // finishRecreate consumes one suspend and installs the new instance.
  // A failed postRestart resuspends the cell, leaves its already suspended
  // survivors alone and tells the parent (Pekko dungeon/FaultHandling.scala:278–314).
  pure def finishRecreate(md: Mode, x: World, n: str, ok: bool, rd: Directive): World = {
    val a = act(x, n)
    val early = a.children.exists(c => x.g.asked.contains(refOf(x, c)))
    val x1 = {
      ...x,
      g: {
        ...x.g,
        restartedWhileDying: x.g.restartedWhileDying or a.toDie.size() > 0,
        restartedBeforeAnAskedChildEnded: x.g.restartedBeforeAnAskedChildEnded or early,
      },
    }
    val keep = md == KeepSuspended
    val x2 = updA(x1, n, y => {
      ...y, inst: true, instance: y.instance + 1, wait: WNone, toDie: Set(), suspend: if (keep) y.suspend else less(y.suspend), failed: "",
      restarting: less(y.restarting),
    })
    if (not(ok) and x2.b.fails > 0) {
      val x3 = updA({ ...x2, b: { ...x2.b, fails: x2.b.fails - 1 } }, n,
        y => { ...y, fatal: true, suspend: y.suspend + 1, staleFailed: "", staleFailedInc: 0 })
      if (md == DirectPostRestartStop) {
        val wrong = { ...x3, g: { ...x3.g, invalidPostRestartStop: true } }
        handleTerminate(md, wrong, n)
      } else if (md == StopAtTheTail) sendSys(x3, n, SelfStopAfterRestart)
      else tellFailure(md, x3, n, PostRestartFailure, rd, true)
    } else {
      val x3 = updA(x2, n, y => { ...y, restarts: y.restarts + 1 })
      if (md == NoSurvivorRecreate) x3 else sendToChildren(md, x3, a.children, _ => Recreate)
    }
  }

  // The first half of faultRecreate: preRestart stops all or none of the
  // children; postRestart waits for the dying ones (Recreation). `preOk` is
  // false for a preRestart that panics under the catcher (#336). Pekko logs
  // the panic as PreRestartException and goes on as after a preRestart that
  // returned (dungeon/FaultHandling.scala:104-114): the children it stopped
  // before the panic are waited for, and FailedFatally stays unset (only
  // :299 sets it). The log line is not state, so in Fixed a panicking
  // preRestart leaves the same world as one that returned.
  pure def restartActor(md: Mode, x: World, n: str, stopKids: bool, ok: bool, rd: Directive, preOk: bool): World = {
    val a = act(x, n)
    val stopping = if (stopKids and not(a.fatal)) a.children else Set()
    val x0 = {
      ...x,
      g: {
        ...x.g,
        deepestRestart: max(x.g.deepestRestart, a.restarting + 1),
        restartedWhileTerminating: x.g.restartedWhileTerminating or a.wait == WTermination,
      },
    }
    val fatal = not(a.fatal) and not(preOk) and md == PreRestartPanicFatal
    val checked = { ...x0, g: { ...x0.g, preRestartPanicSetFatal: x0.g.preRestartPanicSetFatal or fatal } }
    val x1 = updA(checked, n, y => { ...y, toDie: y.toDie.union(stopping), restarting: y.restarting + 1,
      fatal: y.fatal or fatal, preRestarts: y.preRestarts + (if (a.fatal) 0 else 1), staleFailed: "", staleFailedInc: 0 })
    val x2 = recordAsked(sendTerminateTo(x1, stopping), stopping)
    val dying = act(x2, n).toDie
    val unsuspended = a.suspend == 0
    if (not(a.fatal) and not(preOk) and md == PreRestartPanicAborts) x2
    // Pekko's assert after preRestart and clearActorFields
    // (dungeon/FaultHandling.scala:113) throws, and the run unwinds (see
    // unwind). The instance stays (clearActorFields leaves `actor` set,
    // ActorCell.scala:737-740), so the next Recreate runs preRestart again.
    else if (unsuspended)
      updA({ ...x2, unwinding: n, g: { ...x2.g, thrown: x2.g.thrown.union(Set(refOf(x2, n))) } }, n,
        y => { ...y, restarting: less(y.restarting) })
    else if (dying.size() > 0 and md != NoRecreationWait) {
      val unasked = dying.exists(c => not(x2.g.asked.contains(refOf(x2, c))))
      val x3 = { ...x2, g: { ...x2.g, restartWaitedForAnUnaskedChild: x2.g.restartWaitedForAnUnaskedChild or unasked } }
      updA(x3, n, y => { ...y, wait: WRecreation })
    }
    else finishRecreate(md, x2, n, ok, rd)
  }

  // faultResume: without an instance, the retried start (Pekko turns the
  // Resume into a Create); else undo one suspend, clear the failure when the
  // Resume answers it, and resume the children, the perpetrator with the
  // cause (resumeChildren).
  pure def faultResume(md: Mode, x: World, n: str, byFailure: bool, ok: bool, rd: Directive): World = {
    val a = act(x, n)
    if (not(a.inst)) faultCreate(md, x, n, ok, rd)
    else if (a.fatal and byFailure and a.wait == WNone) restartActor(md, x, n, false, ok, rd, true)
    else {
      val x1 = updA(x, n, y => {
        ...y,
        suspend: less(y.suspend),
        failed: if (byFailure) "" else y.failed,
        resumedWhileTerminating: y.resumedWhileTerminating or (byFailure and y.wait == WTermination),
      })
      if (md == NoSuspendChildren) x1
      else sendToChildren(md, x1, a.children, c => Resume(byFailure and c == a.failed and md != ResumeWithoutCause))
    }
  }

  // faultSuspend: suspend the actor and its children.
  pure def faultSuspend(md: Mode, x: World, n: str): World = {
    val a = act(x, n)
    val x1 = updA(x, n, y => { ...y, suspend: y.suspend + 1 })
    if (md == NoSuspendChildren) x1 else sendToChildren(md, x1, a.children, _ => Suspend)
  }

  // faultRecreate (dungeon/FaultHandling.scala:92-118): the retried start when
  // there is no instance (:93-96, before the check of isNormal, so an actor
  // whose start failed and that waits in Termination is created again; #348),
  // the faultResume that keeps the suspend count balanced for an actor that
  // waits in Termination (:115-117), or a restart. An actor that waits in
  // Creation or Recreation keeps the Recreate aside (state 2) and only gets
  // here under NoStashWhileWaiting or HandleRecreateUnderCreation, whose
  // nested restart this model keeps to show; Pekko's isNormal is false there
  // too, but no Recreate reaches it.
  pure def faultRecreate(md: Mode, x: World, n: str, stopKids: bool, ok: bool, rd: Directive, preOk: bool): World = {
    val a = act(x, n)
    val unsuspended = a.suspend == 0
    val x1 = {
      ...x,
      g: {
        ...x.g,
        recreateReachedUnsuspended: x.g.recreateReachedUnsuspended or unsuspended,
        recreateReachedUnsuspendedUnexpected: x.g.recreateReachedUnsuspendedUnexpected
          or (unsuspended and not(skippedByStaleFailed(x, n))),
      },
    }
    if (md == IgnoreUndecidedRecreate and a.phase == StartFailed and not(a.startDecided)) x
    else if (not(a.inst)) faultCreate(md, x, n, ok, rd)
    else if (a.wait == WTermination and md != RestartWhileTerminating) faultResume(md, x, n, false, ok, rd)
    else restartActor(md, x1, n, stopKids, ok, rd, preOk)
  }

  // handleFailure in the parent's run: only a child the parent holds, by the
  // incarnation the Failed names, is decided for. Restart (while the budget
  // lasts) sends Recreate, to every child under all-for-one with a Suspend
  // first for those that did not fail; Stop sends Terminate; a failing
  // decider fails the parent (escalation), with the child as perpetrator.
  //
  // UntoldEscalation: c6a52e7's choose_decision ran the decider of the
  // strategy the failed child applies to its own children when no
  // all-for-one strategy decided, the deciding actor's strategy had no
  // decider of its own and the child's failure was not an escalation (the
  // child's perpetrator is the child itself; 890918a, executor_value.rs
  // 3655-3699); a panic of that decider in an actor without a parent was
  // left untold (:3558-3560). The model has no deciders, so the mode reads
  // p's strategy as one without a decider of its own and the child's as one
  // with a decider: a failing decision of p under one-for-one on a failure
  // that is not an escalation is the child's decider. An escalated failure
  // and all-for-one are told, as in c6a52e7. Left out: a decider of p's own
  // that fails in the same place, which c6a52e7 tells.
  pure def handleFailed(md: Mode, x: World, n: str, f: Fail, d: Directive, rd: Directive): World = {
    val a = act(x, n)
    val c = f.ref.name
    val escalated = act(x, c).failed != "" and act(x, c).failed != c
    val untold = md == UntoldEscalation and not(isAllForOne(x, n)) and not(escalated)
    val known = a.children.contains(c) and (md == NoChildCheck or act(x, c).inc == f.ref.inc)
    val postRestart = f.kind == PostRestartFailure
    // Pekko FaultHandling.scala:306 sets currentMessage = Envelope(f, f.child, system)
    // on entry and does not clear it when handleFailure returns.
    val x0 = updA({ ...x, g: { ...x.g, decidedWithoutInstance: x.g.decidedWithoutInstance or (known and not(a.inst)),
      postRestartDecisions: x.g.postRestartDecisions + (if (known and postRestart) 1 else 0) } },
      n, y => { ...y, staleFailed: c, staleFailedInc: f.ref.inc })
    // Pekko's Stop is context.stop on each child it stops (actor/FaultHandling.scala:565
    // and :677), which marks the child in the parent's toDie (dungeon/Children.scala:132-145).
    val allSiblings = isAllForOne(x0, n)
    val missesSibling = allSiblings and postRestart and md == PostRestartStopsOnlyFailedChild
    val stopped = if (allSiblings and not(missesSibling)) a.children else Set(c)
    val stopAll = {
      val checked = { ...x0, g: { ...x0.g, incompletePostRestartStop: x0.g.incompletePostRestartStop
        or (missesSibling and a.children.size() > 1) } }
      val sent = stopped.fold(checked, (acc, child) => supervisionStop(md, acc, child, n, f.kind))
      val x1 = recordAsked(sent, stopped)
      if (md == UnmarkedStopDecision) x1 else updA(x1, n, y => { ...y, toDie: y.toDie.union(stopped) })
    }
    if (not(known)) x0
    else match effectiveDirective(f.kind, d) {
      | DRestart =>
        if (x0.b.restarts > 0) {
          val x1 = updA({ ...x0, b: { ...x0.b, restarts: x0.b.restarts - 1 } }, c, y => { ...y, startDecided: f.kind == StartFailure })
          if (isAllForOne(x1, n))
            a.children.fold(x1, (acc, s) =>
              sendSys(if (s == c or md == NoSuspendFirst) acc else sendSys(acc, s, Suspend), s, Recreate))
          else sendSys(x1, c, Recreate)
        } else stopAll
      | DStop => stopAll
      | DResume => sendTo(x0, if (md == ResumeSiblings) a.children else Set(c), Resume(true))
      | DDefault => x0
      | DEscalate =>
        failActorWith(md, { ...x0, b: { ...x0.b, fails: less(x0.b.fails) } }, n, f.kind, rd, not(untold), true)
    }
  }

  // The first Create (the only one in stage 4b: a retried start is a
  // Recreate). An actor that already stops does nothing.
  pure def handleCreate(md: Mode, x: World, n: str, ok: bool, rd: Directive): World = {
    val a = act(x, n)
    if (a.wait == WTermination or a.handledCreate) x else create(md, x, n, ok, rd)
  }

  // Terminate: unwatch, stop every child, and wait for them (suspended), or
  // finish at once when there is none. An actor that already stops asks
  // every child to stop again and adds no suspend (Pekko's terminate runs
  // children.foreach(stop) each time, dungeon/FaultHandling.scala:188, and
  // skips the suspend for an actor that was terminating, :198-205; #348).
  // NoRestopWhileTerminating is the fraktor main before #348: a second
  // Terminate does nothing.
  pure def handleTerminate(md: Mode, xin: World, n: str): World = {
    val a = act(xin, n)
    // The ghost: every actor whose stop a retried start undid, at or below
    // n, is reached by this stop.
    val x = ACTORS.filter(c => isOpen(xin, c) and act(xin, c).undone > 0 and (c == n or ANCESTORS.get(c).contains(n)))
      .fold(xin, (acc, c) => updA(acc, c, y => { ...y, stoppedSinceUndo: true }))
    if (a.wait == WTermination)
      if (md == NoRestopWhileTerminating) x
      else {
        val x2 = if (md == NoTerminateToChildren) x else terminateChildren(md, x, a.children)
        updA(recordAsked(x2, a.children), n, y => { ...y, toDie: y.children })
      }
    else {
      val x0 = if (md == NotifyBeforePostStop) { ...x, notices: bump(x.notices, refOf(x, n)) } else x
      val x1 = if (md == EarlyNameRelease) releaseName(x0, n) else x0
      val x2 = if (md == NoTerminateToChildren) x1 else terminateChildren(md, x1, a.children)
      if (a.children.size() > 0 and md != CloseWithChildren)
        updA(recordAsked(x2, a.children), n, y => {
          ...y,
          toDie: y.children,
          wait: WTermination,
          suspend: y.suspend + 1,
          failed: if (md == NoSetFailedOnTerminate or y.fatal) y.failed else n,
          resumedWhileTerminating: false,
        })
      else finishTerminate(md, x2, n)
    }
  }

  // A child's notice: the name is free, the supervisorStrategy's
  // handleChildTerminated hook runs (Pekko FaultHandling.scala:333-340; a
  // failure calls handleInvokeFailure, which may see a stale Failed envelope
  // in currentMessage), and the last of the children waited for lets the actor
  // finish what it waited for.
  pure def handleChildTerm(md: Mode, x: World, n: str, r: Ref, ok: bool, rd: Directive, childTermOk: bool): World = {
    val x1 = if (act(x, r.name).inc == r.inc) releaseName(x, r.name) else x
    val a = act(x1, n)
    val toDie = a.toDie.exclude(Set(r.name))
    val x2 = updA(x1, n, y => { ...y, toDie: toDie })
    val x3 =
      if (not(childTermOk) and x2.b.fails > 0 and act(x2, n).inst)
        failActor(md, { ...x2, b: { ...x2.b, fails: x2.b.fails - 1 } }, n, false, rd, true, false)
      else x2
    if (a.wait != WNone and toDie.size() == 0)
      match a.wait {
        | WTermination => finishTerminate(md, x3, n)
        | WCreation => finishCreate(md, x3, n, ok, rd)
        | WRecreation => finishRecreate(md, x3, n, ok, rd)
        | WNone => x3
      }
    else x3
  }

  pure def answersAFailure(m: Sys): bool = match m {
    | Recreate => true
    | Resume(byFailure) => byFailure
    | Terminate => true
    | SupervisorStop(_) => true
    | _ => false
  }

  pure def handleSys(md: Mode, xin: World, n: str, m: Sys, ok: bool, d: Directive, rd: Directive, stopKids: bool, preOk: bool): World = {
    val x = if (answersAFailure(m)) { ...xin, g: { ...xin.g, thrown: xin.g.thrown.exclude(Set(refOf(xin, n))) } } else xin
    match m {
      | Create => handleCreate(md, x, n, ok, rd)
      | Terminate => handleTerminate(md, x, n)
      | SelfStopAfterRestart => handleTerminate(md, { ...x, g: { ...x.g, invalidPostRestartStop: true } }, n)
      | SupervisorStop(parent) => handleTerminate(md, { ...x, g: { ...x.g,
          interruptedReplay: x.g.interruptedReplay or act(x, n).replay > 0,
          invalidPostRestartStop: x.g.invalidPostRestartStop or parent != PARENT_OF.get(n) } }, n)
      | Resume(byFailure) => faultResume(md, x, n, byFailure, ok, rd)
      | Suspend => faultSuspend(md, x, n)
      | Recreate => faultRecreate(md, x, n, stopKids, ok, rd, preOk)
      | Failed(f) => handleFailed(md, x, n, f, d, rd)
      | ChildTerm(r) => handleChildTerm(md, x, n, r, ok, rd, preOk)
    }
  }

  // Once the actor's state goes down (Pekko: newState < currentState), what
  // the run kept aside comes back before the rest of the queue.
  pure def unstashIfDown(md: Mode, x: World, n: str, before: int): World = {
    val a = act(x, n)
    if (isOpen(x, n) and stateOf(md, a) < before and a.stash.length() > 0)
      updA(x, n, y => { ...y, sys: y.stash.concat(y.sys), replay: y.replay + y.stash.length(), stash: [] })
    else x
  }

  // ---- actions -----------------------------------------------------------

  action setWorld(x: World): bool = all { w' = x, mode' = mode }

  // actorOf: refused when the name is taken or the parent is stopping. The
  // child gets Create and then one Suspend for each suspend of its parent's
  // mailbox (Pekko's Children.makeChild), so a child created under a
  // suspended parent (from a hook such as handleChildTerminated or
  // preRestart, or from outside) is suspended like the children the
  // parent's failure or Suspend reached. The model leaves out a spawn while
  // the parent waits in Creation (it has no instance, so only an outside
  // spawn could), and reuses a slot only once the run of its old incarnation
  // has sent both notices (a real name gets a new cell, so nothing of the old
  // one is lost).
  action spawn(n: str): bool = {
    val q = PARENT_OF.get(n)
    val carried = if (q == ROOT or mode == NoSuspendInheritance) 0 else act(w, q).suspend
    all {
      w.b.spawns > 0,
      not(childrenOf(w, q).contains(n)),
      act(w, n).pending == NNone,
      if (q == ROOT) not(w.guardianDown) or mode == GuardianKeepsSpawning
      else isOpen(w, q) and (
        Set(WNone, WRecreation).contains(act(w, q).wait)
          or (mode == SpawnWhileTerminating and act(w, q).wait == WTermination)
      ),
      val born = {
        ...fresh(act(w, n).inc + 1), phase: Unborn, sys: range(0, carried).foldl([Create], (acc, _) => acc.append(Suspend)),
        created: SPAWNS - w.b.spawns,
      }
      val spawnedWhileTerm = q != ROOT and act(w, q).wait == WTermination
      setWorld(setChildren({
        ...updA(w, n, _ => born),
        g: { ...w.g, spawnedWhileTerminating: w.g.spawnedWhileTerminating or spawnedWhileTerm },
        b: { ...w.b, spawns: w.b.spawns - 1 },
      }, q,
        childrenOf(w, q).union(Set(n)))),
    }
  }

  action send(n: str): bool = all {
    w.b.messages > 0,
    act(w, n).phase != Free,
    val spent = { ...w, b: { ...w.b, messages: w.b.messages - 1 } }
    setWorld(
      if (isOpen(w, n)) updA(spent, n, a => { ...a, queue: a.queue.append(Plain) })
      else { ...spent, g: { ...spent.g, deadLettered: spent.g.deadLettered + 1 } }
    ),
  }

  // A stop by anyone but the parent: system.stop of an actor below the top
  // level (ActorSystem.scala:977), an actor that stops itself, a stop by
  // another actor, PoisonPill. Terminate on the target's system queue, and
  // the parent's toDie is left as it is (Children.stop marks only a child the
  // caller holds, dungeon/Children.scala:133; #347). Under SyncStop the
  // executor stops an actor without children at once, outside its run. The
  // parent's own stops are in the parent's steps: Terminate, faultCreate, a
  // preRestart that stops the children, and the Stop of a decision. A parent
  // that stops its own child in receive is not an action of its own: it
  // leaves the same state as the Stop of a decision (the child in toDie while
  // the parent waits for nothing).
  action stop(n: str): bool = all {
    w.b.stops > 0,
    act(w, n).phase != Free,
    val spent = { ...w, b: { ...w.b, stops: w.b.stops - 1 } }
    val q = PARENT_OF.get(n)
    // A parent already waiting in Recreation also waits for this child, so
    // the mark is the one restartActor sets for a child it never asked to
    // stop.
    val marked =
      if (mode == MarkAnyStop and q != ROOT and act(spent, q).children.contains(n)) {
        val unasked = act(spent, q).wait == WRecreation and not(spent.g.asked.contains(refOf(spent, n)))
        val x1 = { ...spent, g: { ...spent.g, restartWaitedForAnUnaskedChild: spent.g.restartWaitedForAnUnaskedChild or unasked } }
        updA(x1, q, y => { ...y, toDie: y.toDie.union(Set(n)) })
      }
      else spent
    setWorld(
      if (mode == SyncStop and isOpen(w, n) and act(w, n).children.size() == 0) finishTerminate(mode, spent, n)
      else sendSys(marked, n, Terminate)
    ),
  }

  // One system message of the actor's run, kept aside when the actor's state
  // says so. `ok` is the outcome of a creation this step runs, `d` the
  // decision on a Failed, `rd` the guardian's decision on a failure this step
  // reports to it, `stopKids` what a preRestart this step runs does, and
  // `preOk` whether that preRestart returns (false: it panics, #336).
  action runSysWith(n: str, ok: bool, d: Directive, rd: Directive, stopKids: bool, preOk: bool): bool = {
    val a = act(w, n)
    all {
      isOpen(w, n),
      a.sys.length() > 0,
      w.unwinding == "",
      d != DEscalate or w.b.fails > 0,
      val m = a.sys.head()
      val st = stateOf(mode, a)
      val x = updA(w, n, y => { ...y, sys: y.sys.tail() })
      val handled =
        if (mode == DropRecreateWhileWaiting and st == 2 and m == Recreate) x
        else if (shouldStash(mode, m, st)) updA(x, n, y => { ...y, stash: y.stash.append(m) })
        else handleSys(mode, x, n, m, ok, d, rd, stopKids, preOk)
      val consumed = updA(handled, n, y => { ...y, replay: if (a.replay > 0) less(y.replay) else y.replay })
      setWorld(unstashIfDown(mode, consumed, n, st)),
    }
  }

  // A run step whose preRestart returns.
  action runSys(n: str, ok: bool, d: Directive, rd: Directive, stopKids: bool): bool =
    runSysWith(n, ok, d, rd, stopKids, true)

  // A run step with the defaults: a creation succeeds or fails by `ok`, a
  // Failed is decided Restart, and preRestart keeps the children and returns.
  action sysStep(n: str, ok: bool): bool = runSys(n, ok, DRestart, DRestart, false)

  // #1542 (ActorLifeCycleSpec.scala:132, dungeon/FaultHandling.scala:254-257):
  // Terminate arrives at an actor with an instance and no remaining children,
  // and aroundPostStop() throws an exception.
  action runSysPostStopFail(n: str): bool = {
    val a = act(w, n)
    all {
      isOpen(w, n),
      a.sys.length() > 0,
      a.sys.head() == Terminate,
      a.inst,
      a.children.size() == 0,
      w.unwinding == "",
      val st = stateOf(mode, a)
      val x = updA(w, n, y => { ...y, sys: y.sys.tail() })
      val handled = finishTerminateWith(mode, x, n, false)
      val consumed = updA(handled, n, y => { ...y, replay: if (a.replay > 0) less(y.replay) else y.replay })
      setWorld(unstashIfDown(mode, consumed, n, st)),
    }
  }

  // One normal message, which the mailbox hands over only when no system
  // message waits and the mailbox is not suspended. It may fail (under the
  // catcher): handleInvokeFailure.
  action receive(n: str, fails: bool, rd: Directive): bool = {
    val a = act(w, n)
    val q = PARENT_OF.get(n)
    all {
      isOpen(w, n),
      a.suspend == 0,
      a.sys.length() == 0,
      a.queue.length() > 0,
      w.unwinding == "",
      val early = match a.queue.head() {
        | TermOf(r) => a.children.contains(r.name) and act(w, r.name).inc == r.inc
        | Plain => false
      }
      val failNow = fails and w.b.fails > 0 and a.inst
      val underFailedParent = q != ROOT and act(w, q).failed != ""
      val g1 = {
        ...w.g,
        receivedWithoutInstance: w.g.receivedWithoutInstance or not(a.inst),
        receivedWhileWaiting: w.g.receivedWhileWaiting or a.wait != WNone,
        termBeforeChildTerm: w.g.termBeforeChildTerm or early,
        receivedUnderAFailedParent: w.g.receivedUnderAFailedParent or underFailedParent,
        receivedUnderAFailedParentUnexpected: w.g.receivedUnderAFailedParentUnexpected
          or (underFailedParent and not(skippedByStaleFailed(w, n))),
      }
      // Pekko ActorCell.scala:572 overwrites currentMessage on invoke entry
      // before user receive runs, so a receive failure never sees a stale Failed envelope.
      val x = updA({ ...w, g: g1, b: if (failNow) { ...w.b, fails: w.b.fails - 1 } else w.b }, n, y => {
        ...y, queue: y.queue.tail(), staleFailed: "", staleFailedInc: 0,
      })
      setWorld(if (failNow) failActor(mode, x, n, false, rd, true, false) else x),
    }
  }

  // systemInvoke's catch of the failure that a run of a system message threw
  // (ActorCell.scala:542-543): handleInvokeFailure (dungeon/FaultHandling.scala
  // :215-234) suspends the actor and its children and tells the parent of the
  // actor's own failure. The AssertionError of faultRecreate is NonFatal and
  // not an Exception (actor/FaultHandling.scala:218-223). `rd` is the
  // guardian's decision for a top-level actor.
  action unwind(n: str, rd: Directive): bool = all {
    w.unwinding == n,
    setWorld(failActorWith(mode, { ...w, unwinding: "" }, n, NonExceptionFailure, rd, true, false)),
  }

  // fraktor's release build before #1150: no check, so the restart goes on
  // past the assert to the second half (the wait for the dying children, or
  // finishRecreate), whose resume answers no suspend. Not in `step`.
  action assertBugGoesOnRestarting(n: str): bool = all {
    w.unwinding == n,
    val x = updA({ ...w, unwinding: "", g: { ...w.g, recreatedUnsuspended: true } }, n,
      y => { ...y, restarting: y.restarting + 1 })
    setWorld(if (act(x, n).toDie.size() > 0) updA(x, n, y => { ...y, wait: WRecreation })
      else finishRecreate(mode, x, n, true, DRestart)),
  }

  // fraktor's debug build before #1150: the debug_assert! panicked, the
  // panic reached FatalOnUnwind and the process ended. Nothing caught the
  // failure, so the actor is not suspended and no parent learns of it. Not
  // in `step`.
  action unwindBugEndsTheProcess(n: str): bool = all {
    w.unwinding == n,
    setWorld({ ...w, unwinding: "" }),
  }

  // The second notice of finishTerminate.
  action tellRest(n: str): bool = {
    val a = act(w, n)
    all {
      a.pending != NNone,
      val x = updA(w, n, y => { ...y, pending: NNone })
      setWorld(if (a.pending == NWatchers) tellWatchers(mode, x, n) else tellParent(x, n)),
    }
  }

  // Kill or PoisonPill sent to /user from outside (ActorSystemSpec.scala:331-337:
  // `system.actorSelection("/user") ! Kill`). Kill fails /user, and the root
  // guardian's strategy stops it (ActorRefProvider.scala:525-529); PoisonPill
  // stops it. Both end in stopGuardian. Kill and PoisonPill to the root or the
  // system guardian end the system the same way, and the model does not tell
  // them apart. With no top-level actor the system just ends, which the model
  // leaves out.
  action killGuardian: bool = all {
    not(w.fnRoot),
    not(w.guardianDown),
    w.rootChildren.size() > 0,
    setWorld(stopGuardian(mode, w)),
  }

  // Before the first spawn: ROOT stands for a function reference parent
  // (testkit's child_actor_of) instead of the /user guardian. The runs use
  // it; the simulation chooses fnRoot in init instead.
  action rootIsAFunctionRef: bool = all {
    not(w.fnRoot),
    not(w.guardianDown),
    w.b.spawns == SPAWNS,
    setWorld({ ...w, fnRoot: true }),
  }

  // ---- invariants --------------------------------------------------------

  def phaseOf(n: str): Phase = act(w, n).phase

  // T1, T2: an actor closes, and so runs postStop, only once every child has
  // gone and the actor has handled its notice.
  val noCloseBeforeChildren = ACTORS.forall(n => not(isOpen(w, n)) implies act(w, n).children.size() == 0)
  // No child's notice reaches a closed parent.
  val noLostChildTerminated = w.g.lostChildTerm == 0
  // A live actor holds its name in its parent, and a held name has an actor.
  val namesHeldWhileLive = ACTORS.forall(n =>
    Set(Unborn, Alive, StartFailed).contains(phaseOf(n)) implies childrenOf(w, PARENT_OF.get(n)).contains(n))
  val heldNamesHaveActors = ACTORS.union(Set(ROOT)).forall(q =>
    (q == ROOT or phaseOf(q) != Free) implies childrenOf(w, q).forall(c => phaseOf(c) != Free))
  // T3, T4: a watcher learns of a stop only after postStop and the close.
  val noticesAfterTheEnd = w.notices.keys().forall(r => act(w, r.name).inc > r.inc or Set(Closed, Free).contains(phaseOf(r.name)))
  // T4: each incarnation's end is told once to its watchers and once to its
  // parent, and its postStop runs at most once.
  val noticesOnce = w.notices.keys().forall(r => w.notices.get(r) <= 1)
    and w.parentNotices.keys().forall(r => w.parentNotices.get(r) <= 1)
  val postStopOnce = ACTORS.forall(n => act(w, n).postStops <= 1)
  // T4: a parent that also watches handles the child's end before its Terminated.
  val parentLearnsBeforeWatchers = not(w.g.termBeforeChildTerm)
  // T1: an actor that is stopping has stopped watching.
  val noTerminatedToAStoppingWatcher = not(w.g.terminatedToAStoppingWatcher)
  // Create is handled before Terminate: an actor closes only after its Create.
  val createBeforeTerminate = ACTORS.forall(n => phaseOf(n) == Closed implies act(w, n).handledCreate)
  // `receive` runs only on an instance, and never while the actor waits for children.
  val noReceiveWithoutInstance = not(w.g.receivedWithoutInstance)
  val noReceiveWhileWaiting = not(w.g.receivedWhileWaiting)
  // An actor that failed to start stays suspended until a retried start.
  val failedStartStaysSuspended = ACTORS.forall(n => phaseOf(n) == StartFailed implies act(w, n).suspend >= 1)
  // A retried start builds the instance only after the attempt's children have gone.
  val retryWithoutTheAttemptsChildren = not(w.g.createdWithStaleChildren)
  // postRestart runs only after the children that preRestart stopped have gone.
  val restartAfterStoppedChildren = not(w.g.restartedWhileDying)
  // A restart never begins while a restart of the same actor is under way
  // (depth 1, #251).
  val recoveryNotNested = w.g.deepestRestart <= 1
  // Stage 4b: the children of an actor whose failure is not answered yet do
  // not receive (the recursive suspend of handleInvokeFailure), except a
  // child skipped because a stale Failed envelope was still in
  // currentMessage when handleChildTerminated failed (Pekko FH220-225, #490).
  val noReceiveUnderAFailedParent = not(w.g.receivedUnderAFailedParentUnexpected)
  // Stage 4b: a parent decides only with an instance (its strategy), so a
  // Failed waits while the parent is suspended.
  val decideWithInstance = not(w.g.decidedWithoutInstance)
  // Stage 4b: the second half of every restart and every retried start run
  // on a suspended actor, so the resume of finishRecreate and finishCreate
  // answers a suspend (Pekko's asserts in faultRecreate and faultCreate,
  // dungeon/FaultHandling.scala:113, :158; #1150).
  val recreateWhileSuspended = not(w.g.recreatedUnsuspended)
  // Stage 4b: a Recreate reaches an actor that is not suspended only when the
  // actor (or one above it) was skipped from Suspend by a stale Failed
  // envelope in handleChildTerminated (Pekko FH220-225, #490). There the
  // assert of faultRecreate fails the actor (FH113, #1150).
  val recreateReachesASuspendedActor = not(w.g.recreateReachedUnsuspendedUnexpected)
  // #1278: a run of a system message that threw is the actor's own failure,
  // which reaches its supervisor: once the run has unwound, until the
  // parent's answer reaches the actor, the actor holds the failure (Pekko's
  // _failed, or FailedFatally) and stays suspended for it.
  val sysFailureReachesTheSupervisor = w.g.thrown.forall(r =>
    (isOpen(w, r.name) and act(w, r.name).inc == r.inc and w.unwinding != r.name)
      implies (act(w, r.name).failed != "" or act(w, r.name).fatal))
  // Stage 4b: a run keeps system messages aside only while the actor is
  // suspended or waits for children.
  val postRestartStopIsByParent = not(w.g.invalidPostRestartStop)
    and ACTORS.forall(n => act(w, n).sys.select(m => m == SelfStopAfterRestart).length() == 0)
  val postRestartStopFollowsReplay = not(w.g.interruptedReplay)
  val postRestartStopReachesSiblings = not(w.g.incompletePostRestartStop)
  val preRestartPanicIsNotFatal = not(w.g.preRestartPanicSetFatal)
  // #347: a restart waits for exactly the children its parent stopped
  // itself and that have not gone yet: not for a child stopped by anyone
  // else (dungeon/Children.scala:133), and not without one the parent
  // stopped (dungeon/FaultHandling.scala:114 with the shallDie of :132-145).
  val restartWaitsForWhatTheParentStopped =
    not(w.g.restartWaitedForAnUnaskedChild) and not(w.g.restartedBeforeAnAskedChildEnded)
  // #348: an actor that waits in Termination is only suspended (Pekko's
  // SuspendedState), so it keeps aside nothing but Failed (StashWhenFailed,
  // dispatch/sysmsg/SystemMessage.scala:274-277); a Recreate, Suspend or
  // Resume reaches faultRecreate, faultSuspend or faultResume
  // (ActorCell.scala:515-520, 535-537).
  val terminationKeepsOnlyFailed = ACTORS.forall(n =>
    (isOpen(w, n) and act(w, n).wait == WTermination) implies act(w, n).stash.select(m => not(isFailed(m))).length() == 0)
  // #348: an actor with an instance that waits in Termination is never
  // restarted: faultRecreate runs faultResume for it
  // (dungeon/FaultHandling.scala:115-117).
  val noRestartWhileTerminating = not(w.g.restartedWhileTerminating)
  val stashOnlyWhileSuspended = ACTORS.forall(n => isOpen(w, n) and act(w, n).stash.length() > 0 implies stateOf(mode, act(w, n)) > 0)
  // When nothing is in progress, nobody waits for a child: every wait ends.
  val settled = w.unwinding == "" and ACTORS.forall(n => act(w, n).sys.length() == 0 and act(w, n).pending == NNone)
  // Left out (#348): the actors around one whose stop a retried start undid
  // (inAnUndoneLine): that actor, the actors below it, the actors above it,
  // and the other children of its parent with theirs. It is created again
  // and never ends unless it is stopped again, so while nobody stops it or an
  // actor above it again, a parent that waits for it (its terminate, a
  // retried start or a restart) waits on, and so does every actor above
  // (dungeon/FaultHandling.scala:200-210, 345-350 go no further). A stop that
  // comes after the undo ends the line (aStopAfterAnUndoEnds): Pekko's
  // terminate asks every child to stop each time (:188). The undo may also
  // come back after a later stop: a Recreate kept aside in Creation (state 2)
  // comes back once that stop's Terminate drops the state to 1
  // (ActorCell.scala:545-548) and undoes the stop again (:93-96);
  // a parent whose restart waits on leaves its other children with the
  // Suspend of its failure, which only the end of the restart answers
  // (:293-297). The Resume that undoes a stop may come from the child's own
  // parent: a parent that stops runs faultResume for a Recreate (:115-117),
  // whose resumeChildren (dungeon/Children.scala:216-222) sends it, and the
  // child's faultResume turns it into faultCreate (:137-140).
  def undid(c: str): bool = isOpen(w, c) and act(w, c).undone > 0
  def inAnUndoneLine(n: str): bool = ACTORS.exists(c => undid(c) and (
    n == c or ANCESTORS.get(c).contains(n) or ANCESTORS.get(n).contains(c)
      or (PARENT_OF.get(c) != ROOT and ANCESTORS.get(n).contains(PARENT_OF.get(c)))))
  val waitsEnd = settled implies ACTORS.forall(n => act(w, n).wait == WNone or inAnUndoneLine(n))
  // When nothing is in progress, no actor with an instance (or about to get
  // one) is left suspended or holds a system message aside: every suspend
  // was answered by one resume (one suspend per failure and per Suspend, one
  // resume per decision's effect and per Recreate or Resume), except the
  // suspend of each stop that a retried start undid (#348: Pekko leaves it,
  // so the actor created again stays suspended; `undone`).
  //
  // Left out: the actors below one whose failed start nobody answers. That
  // is a child of a function reference parent whose decider failed on its
  // failed start (it leaves the child as it is, as in stage 4a; section
  // 11.13.4); its failure suspended its children, and they stay suspended
  // with it. Under the /user guardian nothing is left out: the guardian
  // goes down and stops the child (#335).
  //
  // Also left out (#348): the actors in the line of one whose stop a retried
  // start undid (inAnUndoneLine). That actor is created again but stays
  // suspended (undoneStopStaysSuspended), so its own failure, which its
  // parent decides only once the parent is free, may never be answered, and
  // it keeps aside every Failed of its children (StashWhenFailed); a parent
  // that waits for it waits on (waitsEnd).
  def underAnAbandonedStart(n: str): bool = w.fnRoot and ANCESTORS.get(n).exists(q => phaseOf(q) == StartFailed)
  val settledMeansResumed = settled implies ACTORS.forall(n =>
    (Set(Unborn, Alive).contains(phaseOf(n)) and not(underAnAbandonedStart(n)) and not(inAnUndoneLine(n)))
      implies (act(w, n).suspend == 0 and act(w, n).stash.length() == 0))
  // #348: an actor whose stop a retried start undid keeps the suspend of each
  // such stop (the terminate's, dungeon/FaultHandling.scala:203, which the one
  // resume of finishCreate, :172, does not undo), so once created again it
  // takes no normal message — unless a stale Failed envelope in
  // handleChildTerminated skipped a Suspend to it (or an ancestor), leaving
  // an unmatched Resume/Recreate to consume that suspend (#490).
  val undoneStopStaysSuspended = ACTORS.forall(n =>
    (undid(n) and not(skippedByStaleFailed(w, n))) implies act(w, n).suspend >= act(w, n).undone)
  // #348: a stop that comes after the undo ends the actor created again.
  // When nothing is in progress, no actor whose stop a retried start undid
  // is still open once it, or an actor above it, has handled a Terminate
  // after that undo: Pekko's terminate asks every child to stop each time,
  // also in an actor that already stops (dungeon/FaultHandling.scala:188),
  // and the actor created again, which has no child left, finishes at once
  // (:200-210). Measured in Pekko v2.0.0: stopping the stuck parent again,
  // its parent, or /user ends both (design 11.13.24).
  val aStopAfterAnUndoEnds = settled implies ACTORS.forall(n => not(undid(n) and act(w, n).stoppedSinceUndo))
  // Once the /user guardian has gone down and nothing is in progress, no
  // actor is open: every one below the guardian has stopped, and none
  // started after (#335; ActorSystemSpec.scala:331-337, 376-392).
  // Left out (#348): the line of an actor whose stop a retried start undid
  // (inAnUndoneLine), which stays open; the stop of /user waits for it. The
  // stop of /user reaches the actor created again only when /user went down
  // after the undo (aStopAfterAnUndoEnds); with the undo after it (a Recreate
  // kept aside in Creation that the Terminate of /user gives back, see
  // waitsEnd), nobody stops it again: /user is stopped once.
  val aDownGuardianLeavesNoActor =
    (settled and w.guardianDown) implies ACTORS.forall(n => not(isOpen(w, n)) or inAnUndoneLine(n))
  // The guardian goes down once, and decides nothing while it is down (#335;
  // a second Kill or a failure that reaches it then publishes nothing).
  val guardianGoesDownOnce = w.g.guardianDowns <= 1
  val noDecisionUnderADownGuardian = not(w.g.decidedUnderADownGuardian)

  // #490: entering Termination sets FailedRef(self) unless FailedFatally is
  // already set (Pekko dungeon/FaultHandling.scala:79-82, 198-205), until a
  // Resume(true) clears it via faultResume (:136-153).
  val terminatingMarksSelfFailed = ACTORS.forall(n =>
    (isOpen(w, n) and act(w, n).wait == WTermination and not(act(w, n).resumedWhileTerminating))
      implies (act(w, n).fatal or act(w, n).failed == n))
  // #490: Pekko's _failed is a single field (NoFailedInfo | FailedRef | FailedFatally),
  // so FailedFatally and FailedRef(perpetrator) never hold at the same time (FH72-87).
  val fatalExcludesFailed = ACTORS.forall(n => not(act(w, n).fatal) or act(w, n).failed == "")

  // #1222, #1230: a parent's Suspend, Resume, Recreate and Terminate reach
  // its children by name, as Pekko's TreeMap of the children walks them.
  val childSendsGoByName = w.g.childSends.foldl(true, (ok, order) =>
    ok and order.indices().forall(i => i == 0 or NAME_RANK.get(order[i - 1]) < NAME_RANK.get(order[i])))

  // #1542: SupervisorMiscSpec L143 & ActorLifeCycleSpec L132.
  val noSpawnWhileTerminating = not(w.g.spawnedWhileTerminating)
  val postStopFailuresAreLogged = w.g.postStopErrorsLogged == w.g.postStopFailures
  val postStopFailureStillTerminates = not(w.g.postStopFailureLeftOpen)

  val invariant = noCloseBeforeChildren and noLostChildTerminated and namesHeldWhileLive and heldNamesHaveActors
    and noticesAfterTheEnd and noticesOnce and postStopOnce and parentLearnsBeforeWatchers
    and noTerminatedToAStoppingWatcher and createBeforeTerminate and noReceiveWithoutInstance and noReceiveWhileWaiting
    and failedStartStaysSuspended and retryWithoutTheAttemptsChildren and restartAfterStoppedChildren
    and recoveryNotNested and noReceiveUnderAFailedParent and decideWithInstance and recreateWhileSuspended
    and recreateReachesASuspendedActor and sysFailureReachesTheSupervisor
    and stashOnlyWhileSuspended and postRestartStopIsByParent and postRestartStopFollowsReplay
    and postRestartStopReachesSiblings and preRestartPanicIsNotFatal and waitsEnd and settledMeansResumed
    and aDownGuardianLeavesNoActor and guardianGoesDownOnce and noDecisionUnderADownGuardian
    and restartWaitsForWhatTheParentStopped and terminationKeepsOnlyFailed and noRestartWhileTerminating
    and undoneStopStaysSuspended and aStopAfterAnUndoEnds and terminatingMarksSelfFailed and fatalExcludesFailed
    and childSendsGoByName and noSpawnWhileTerminating and postStopFailuresAreLogged and postStopFailureStillTerminates

  // ---- initial states and the step ---------------------------------------

  action initWith(md: Mode, afo: bool): bool = initWithRoot(md, afo, false)

  // fnRoot: ROOT stands for a function reference parent instead of the /user
  // guardian (see rootIsAFunctionRef).
  action initWithRoot(md: Mode, afo: bool, fnRoot: bool): bool =
    initWithRestartBudget(md, afo, fnRoot, RESTARTS)

  action initWithRestartBudget(md: Mode, afo: bool, fnRoot: bool, restarts: int): bool = all {
    mode' = md,
    w' = {
      actors: ACTORS.mapBy(_ => fresh(0)),
      rootChildren: Set(),
      notices: Map(),
      parentNotices: Map(),
      afo: afo,
      fnRoot: fnRoot,
      guardianDown: false,
      unwinding: "",
      g: {
        receivedWithoutInstance: false, receivedWhileWaiting: false, termBeforeChildTerm: false,
        terminatedToAStoppingWatcher: false, createdWithStaleChildren: false, restartedWhileDying: false,
        receivedUnderAFailedParent: false, receivedUnderAFailedParentUnexpected: false,
        decidedWithoutInstance: false, recreateReachedUnsuspended: false, recreateReachedUnsuspendedUnexpected: false, recreatedUnsuspended: false,
        thrown: Set(), staleFailedSkipped: Set(),
        invalidPostRestartStop: false, interruptedReplay: false, incompletePostRestartStop: false,
        preRestartPanicSetFatal: false, postRestartDecisions: 0,
        deepestRestart: 0, asked: Set(), restartWaitedForAnUnaskedChild: false,
        restartedBeforeAnAskedChildEnded: false, restartedWhileTerminating: false, lostChildTerm: 0, guardianDowns: 0, decidedUnderADownGuardian: false,
        sysDead: 0, deadLettered: 0, childSends: [],
        spawnedWhileTerminating: false, postStopFailures: 0, postStopErrorsLogged: 0, postStopFailureLeftOpen: false,
      },
      b: { spawns: SPAWNS, stops: STOPS, fails: FAILS, messages: MESSAGES, restarts: restarts },
    },
  }

  action init = {
    nondet afo = Bool.oneOf()
    nondet fnRoot = Bool.oneOf()
    initWithRoot(Fixed, afo, fnRoot)
  }

  action step = {
    nondet n = ACTORS.oneOf()
    nondet ok = Bool.oneOf()
    nondet fails = Bool.oneOf()
    nondet d = Set(DRestart, DStop, DEscalate, DDefault, DResume).oneOf()
    nondet rd = Set(DRestart, DStop, DEscalate, DDefault, DResume).oneOf()
    nondet stopKids = Bool.oneOf()
    // Only a Failed reads `d`, so on a Recreate the step reuses it for the
    // preRestart: DEscalate (a failure, so only while `fails` lasts) is a
    // preRestart that panics. A nondet of its own made the 20-step
    // simulation 1.6 to 2.2 times slower (design 11.13.20).
    // An outside Kill of the guardian ends the trace once every actor has
    // closed, so it waits until the budgets for messages, stops and failures
    // are spent (otherwise 38% of the traces took it and the restarts were
    // reached about half as often; design 11.13.21 (d)).
    // A run that threw unwinds before anything else happens.
    if (w.unwinding != "") unwind(w.unwinding, rd)
    else any {
      spawn(n), send(n), stop(n), runSysWith(n, ok, d, rd, stopKids, d != DEscalate), runSysPostStopFail(n),
      receive(n, fails, rd), tellRest(n),
      all { w.b.messages == 0, w.b.stops == 0, w.b.fails == 0, killGuardian },
    }
  }

  // ---- runs: the fixed design, stage 4a ------------------------------------

  // #349: spend the last permission, recover, then request Restart again.
  run guardianRestartBudgetTest =
    initWithRestartBudget(Fixed, false, false, 1).then(spawn("p")).then(sysStep("p", true))
      .then(send("p")).then(receive("p", true, DRestart))
      .expect(w.b.restarts == 0 and act(w, "p").sys == [Recreate])
      .then(sysStep("p", true)).then(send("p")).then(receive("p", true, DRestart))
      .expect(w.b.restarts == 0 and act(w, "p").sys == [Terminate] and invariant)
      .then(sysStep("p", true)).expect(phaseOf("p") == Free and act(w, "p").restarts == 1 and invariant)

  // Spawn the sibling after the first restart: the exhausted all-for-one
  // decision must now mark and stop both children, including the healthy one.
  run parentRestartBudgetTest =
    initWithRestartBudget(Fixed, true, false, 1).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true)).then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).expect(w.b.restarts == 0 and act(w, "c1").sys == [Recreate])
      .then(sysStep("c1", true)).then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true))
      .expect(w.b.restarts == 0 and act(w, "p").toDie == Set("c1", "c2")
        and act(w, "c1").sys == [Terminate] and act(w, "c2").sys == [Terminate] and invariant)

  // Create comes first on the system queue, so a stop asked for before the
  // actor has started runs preStart, then postStop.
  run aStopBehindTheCreateRunsAfterPreStartTest =
    initWith(Fixed, false).then(spawn("p")).then(stop("p")).then(sysStep("p", true)).then(sysStep("p", true))
      .then(tellRest("p"))
      .expect(phaseOf("p") == Free and act(w, "p").postStops == 1 and w.notices.get({ name: "p", inc: 1 }) == 1 and invariant)

  // T1 to T4: the parent stays open and suspended until its last child's
  // notice, and closes in the run that handles it.
  run aParentClosesInTheRunOfItsLastChildsNoticeTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("p")).then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and isOpen(w, "p") and act(w, "p").suspend == 1 and invariant)
      .then(sysStep("c1", true)).then(tellRest("c1")).then(sysStep("p", true))
      .expect(phaseOf("p") == Free and phaseOf("c1") == Free and act(w, "p").postStops == 1 and invariant)

  // The name stays taken until the parent has handled the child's notice.
  run theNameStaysTakenUntilTheParentLearnsTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("c1")).then(sysStep("c1", true))
      .expect(phaseOf("c1") == Closed and childrenOf(w, "p").contains("c1") and invariant)
      .then(tellRest("c1")).then(sysStep("p", true)).then(spawn("c1"))
      .expect(act(w, "c1").inc == 2 and phaseOf("c1") == Unborn and invariant)

  // An actor that failed to start and is stopped runs no postStop. The
  // guardian decides at once (Stop).
  run aFailedStartThatIsStoppedRunsNoPostStopTest =
    initWith(Fixed, false).then(spawn("p")).then(runSys("p", false, DRestart, DStop, false))
      .expect(act(w, "p").sys == [Terminate] and phaseOf("p") == StartFailed and invariant)
      .then(sysStep("p", true))
      .expect(phaseOf("p") == Free and act(w, "p").postStops == 0 and invariant)

  // A retried start stops the children of the failed attempt and creates the
  // instance in the run that handles the last one's notice.
  run aRetriedStartStopsTheAttemptsChildrenFirstTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(sysStep("c1", false)).then(sysStep("g", true)).then(sysStep("g", true))
      .expect(act(w, "g").suspend == 1 and act(w, "p").sys.length() == 1 and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WCreation and phaseOf("c1") == StartFailed and act(w, "c1").suspend == 1)
      .then(sysStep("g", true)).then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").suspend == 0 and phaseOf("g") == Free and invariant)

  // A restart waits for the children its preRestart stopped, and is resumed
  // by finishRecreate.
  run aRestartWaitsForTheChildrenItStoppedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(send("p")).then(receive("p", true, DRestart)).then(runSys("p", true, DRestart, DRestart, true))
      .expect(act(w, "p").wait == WRecreation and act(w, "p").suspend == 1 and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true)).then(sysStep("p", true))
      .expect(act(w, "p").wait == WNone and act(w, "p").suspend == 0 and phaseOf("c1") == Free and invariant)

  // A parent that watches its child handles the child's notice before the
  // child's Terminated (T4).
  run aWatchingParentLearnsOfItsChildFirstTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("c1")).then(sysStep("c1", true)).then(tellRest("c1")).then(sysStep("p", true))
      .then(receive("p", false, DRestart))
      .expect(parentLearnsBeforeWatchers and invariant)

  // ---- runs: the fixed design, stage 4b ------------------------------------

  // #251: a start failure whose decider fails is the parent's failure; the
  // parent's restart recreates the child it keeps, and the retried start runs
  // in the child's own run, after the parent's restart has finished (depth 1).
  run anEscalatedStartFailureIsRetriedAfterTheParentRestartTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", false))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .expect(act(w, "p").failed == "c1" and act(w, "p").sys == [Recreate] and act(w, "c1").sys == []
        and act(w, "c1").suspend == 1 and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "p").restarting == 0 and act(w, "p").suspend == 0 and act(w, "c1").sys == [Recreate]
        and recoveryNotNested and invariant)
      .then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").suspend == 0 and invariant)

  // Stage 4a's two queued retries, the Pekko way: the decision on c1's
  // failed start sends a Recreate; p fails, suspends c1 and is restarted, and
  // its finishRecreate sends c1 another Recreate. The first retry fails again
  // and tells p; the second creates the instance; the decision on the second
  // failure restarts it. Every suspend is answered.
  run twoRecreatesBehindAFailedStartAreBalancedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", false))
      .then(sysStep("p", true)).then(send("p")).then(receive("p", true, DRestart)).then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Recreate, Suspend, Recreate] and invariant)
      .then(sysStep("c1", false)).then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").suspend == 1 and act(w, "p").sys.length() == 1 and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").suspend == 0 and act(w, "c1").restarts == 1 and settled
        and invariant)

  // #254, 1: a Recreate that reaches c1 while it waits for g (its own
  // restart) is kept aside and runs after that restart: c1 restarts twice.
  run aRecreateWhileWaitingForChildrenRunsAfterTheWaitTest =
    initWith(Fixed, true).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true)).then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true))
      .then(runSys("c1", true, DRestart, DRestart, true))
      .expect(act(w, "c1").wait == WRecreation and invariant)
      .then(sysStep("c2", true)).then(sysStep("c2", true)).then(send("c2")).then(receive("c2", true, DRestart))
      .then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Suspend, Recreate] and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").stash == [Suspend, Recreate] and act(w, "c1").sys == [] and invariant)
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").restarts == 1 and act(w, "c1").sys == [Suspend, Recreate] and act(w, "c1").stash == []
        and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").restarts == 2 and act(w, "c1").suspend == 0 and recoveryNotNested and invariant)

  // #254, 2: under all-for-one, a sibling that has not handled its Create is
  // suspended and recreated like the others: Create runs preStart, then the
  // restart runs preRestart and postRestart and counts.
  run anAllForOneRestartRestartsASiblingThatHasNotStartedTest =
    initWith(Fixed, true).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true))
      .expect(act(w, "c2").sys == [Create, Suspend, Recreate] and act(w, "c1").sys == [Recreate] and invariant)
      .then(sysStep("c2", true)).then(sysStep("c2", true)).then(sysStep("c2", true)).then(sysStep("c1", true))
      .expect(act(w, "c2").restarts == 1 and act(w, "c2").suspend == 0 and act(w, "c1").restarts == 1 and settled
        and invariant)

  // A parent whose preRestart keeps its children recreates them once it has
  // restarted (finishRecreate's survivors); its failure suspended them first.
  run aParentsRestartRecreatesTheChildrenItKeepsTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(send("p")).then(receive("p", true, DRestart))
      .expect(act(w, "c1").sys == [Suspend] and act(w, "p").sys == [Recreate] and invariant)
      .then(sysStep("c1", true)).then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").restarts == 1 and act(w, "c1").suspend == 0 and act(w, "p").restarts == 1 and settled
        and invariant)

  // A child's Failed waits while its parent has no instance (StashWhenFailed),
  // and a Failed from an incarnation the parent no longer holds is dropped
  // (handleFailure's uid check).
  run aFailedFromAnOldChildIsDroppedTest =
    initWith(Fixed, false).then(spawn("p")).then(spawn("c1")).then(sysStep("c1", true)).then(send("c1"))
      .then(receive("c1", true, DRestart)).then(sysStep("p", false))
      .expect(phaseOf("p") == StartFailed and act(w, "p").sys.length() == 2 and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "p").stash.length() == 1 and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(sysStep("c1", true)).then(tellRest("c1"))
      .then(sysStep("p", true))
      .expect(phaseOf("p") == Alive and act(w, "p").stash == [] and act(w, "p").sys.length() == 1 and invariant)
      .then(spawn("c1")).then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Create] and act(w, "c1").inc == 2 and invariant)

  // Children.makeChild: c2 is created while p's failure waits for the
  // guardian's Recreate, so it gets p's one suspend as a Suspend behind its
  // Create, and p's finishRecreate answers it with the Recreate it sends to
  // every survivor.
  run aChildCreatedUnderASuspendedParentGetsItsSuspendsTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(send("p")).then(receive("p", true, DRestart)).then(spawn("c2"))
      .expect(act(w, "c2").sys == [Create, Suspend] and act(w, "p").sys == [Recreate] and invariant)
      .then(sysStep("c2", true)).then(sysStep("c2", true)).then(sysStep("c1", true))
      .expect(act(w, "c2").suspend == 1 and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(sysStep("c2", true))
      .expect(act(w, "c1").restarts == 1 and act(w, "c2").restarts == 1 and act(w, "c2").suspend == 0 and settled
        and invariant)

  // The same while p waits in its restart for c2 to stop: c1, stopped by
  // preRestart, is created again (as a handleChildTerminated hook would) and
  // is suspended until the Recreate of p's finishRecreate.
  run aChildCreatedWhileTheParentWaitsIsRecreatedSuspendedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true)).then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("p", true, DRestart, DRestart, true)).then(sysStep("c1", true)).then(sysStep("c1", true))
      .then(tellRest("c1")).then(sysStep("p", true)).then(spawn("c1"))
      .expect(act(w, "c1").inc == 2 and act(w, "c1").sys == [Create, Suspend] and act(w, "p").wait == WRecreation
        and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true)).then(sysStep("c2", true)).then(sysStep("c2", true))
      .then(tellRest("c2")).then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Recreate] and act(w, "c1").suspend == 1 and invariant)
      .then(sysStep("c1", true))
      .expect(act(w, "c1").restarts == 1 and act(w, "c1").suspend == 0 and act(w, "p").restarts == 1 and settled
        and invariant)

  // Under a function reference parent (ROOT), its decider fails on p's
  // escalation of c1's failure and resumes p; p's faultResume passes the
  // cause on to c1, the perpetrator, which clears c1's failure, and g, which
  // c1's failure suspended, is resumed and receives. (Under the /user
  // guardian the same failing decider stops everything: the #335 runs.)
  run aResumeAnswersThePerpetratorsFailureTest =
    initWith(Fixed, false).then(rootIsAFunctionRef).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(sysStep("g", true)).then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DEscalate, DEscalate, false))
      .expect(act(w, "p").failed == "c1" and act(w, "p").sys == [Resume(true)] and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Resume(true)] and invariant)
      .then(sysStep("g", true)).then(sysStep("c1", true)).then(sysStep("g", true)).then(send("g"))
      .then(receive("g", false, DRestart))
      .expect(act(w, "c1").failed == "" and act(w, "c1").suspend == 0 and act(w, "g").suspend == 0 and settled
        and invariant)

  // #478: the decider's Resume answers only the child that failed
  // (actor/FaultHandling.scala:373-376, 429-435). c1 and c2 fail in receive,
  // and both Failed wait on p's queue when p runs: p's Failed for c1 waits
  // before c2 is sent to, as in the system, where p's one run decides both.
  // p resumes c1 with the cause, while c2 stays suspended with its own
  // failure until p restarts it.
  run aResumeAnswersOnlyTheFailedChildTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(send("c2")).then(receive("c2", true, DRestart))
      .then(runSys("p", true, DResume, DRestart, false))
      .expect(act(w, "c1").sys == [Resume(true)] and act(w, "c2").sys == [] and act(w, "c2").suspend == 1
        and act(w, "c2").failed == "c2" and w.b.restarts == RESTARTS and invariant)
      .then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "c2").sys == [Recreate] and invariant)
      .then(sysStep("c1", true)).then(sysStep("c2", true))
      .expect(act(w, "c1").suspend == 0 and act(w, "c1").failed == "" and act(w, "c1").restarts == 0
        and act(w, "c2").suspend == 0 and act(w, "c2").failed == "" and act(w, "c2").restarts == 1
        and settled and settledMeansResumed and invariant)

  // The decider's Resume under all-for-one: Pekko's handleFailure answers it
  // before processFailure (actor/FaultHandling.scala:365-389), so p resumes
  // c1 alone and sends c2 nothing. The replay's strategies are one-for-one,
  // so this run is the model's only.
  run anAllForOneResumeAnswersOnlyTheFailedChildTest =
    initWith(Fixed, true).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DResume, DRestart, false))
      .expect(act(w, "c1").sys == [Resume(true)] and act(w, "c2").sys == [] and w.b.restarts == RESTARTS
        and invariant)
      .then(sysStep("c1", true))
      .expect(act(w, "c1").suspend == 0 and act(w, "c1").failed == "" and act(w, "c2").suspend == 0
        and settled and settledMeansResumed and invariant)

  // #332: c1 fails in receive and suspends g, and the decider of p, a
  // child of the guardian, fails on c1's own failure under one-for-one. p's
  // failure goes to the guardian (dungeon/FaultHandling.scala:306-314,
  // 226-234), whose Restart restarts p; p's finishRecreate restarts c1,
  // which it keeps, and c1's restarts g (:293-297). Nothing stays suspended.
  run aTopLevelActorTellsTheGuardianWhenItsDeciderFailsTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("g", true))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .expect(act(w, "p").failed == "c1" and act(w, "p").sys == [Recreate] and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(sysStep("g", true))
      .expect(act(w, "p").restarts == 1 and act(w, "c1").restarts == 1 and act(w, "g").restarts == 1
        and settled and settledMeansResumed and invariant)

  // The failure leaves c1 suspended. Its kept Failed can be reconsidered
  // when suspension drops, while this default Stop leaves it stashed.
  run aFailedPostRestartLeavesKeptFailedSuspendedUntilParentsStopTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("g", false))
      .then(sysStep("c1", true))
      .expect(act(w, "c1").stash.length() == 1 and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", false))
      .expect(act(w, "c1").fatal and act(w, "c1").wait == WNone and act(w, "c1").suspend == 1
        and act(w, "c1").stash.length() == 1 and act(w, "c1").sys == []
        and act(w, "p").sys == [Failed({ ref: refOf(w, "c1"), kind: PostRestartFailure })] and invariant)
      .then(runSys("p", true, DDefault, DDefault, false)).then(sysStep("c1", true))
      .then(sysStep("g", true)).then(sysStep("g", true)).then(tellRest("g")).then(sysStep("c1", true))
      .then(tellRest("c1")).then(sysStep("p", true))
      .expect(phaseOf("c1") == Free and phaseOf("g") == Free and act(w, "c1").finalStopInstance == 2 and invariant)

  // Reach the G2 wait through real model transitions. c2's all-for-one
  // restart sends Suspend and Recreate while c1 waits for g.
  action reachG2Wait(md: Mode): bool =
    initWith(md, true).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true)).then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true))
      .then(runSys("c1", true, DRestart, DRestart, true)).then(sysStep("c2", true)).then(sysStep("c2", true))
      .then(send("c2")).then(receive("c2", true, DRestart)).then(sysStep("p", true))
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").stash == [Suspend, Recreate])
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("c1", false))

  // The new Stop may be published by p during replay. c1 processes it
  // after the protected prefix; its third instance supplies the final hook.
  run g2ParentsStopWaitsForTheSameSystemInvokeReplayTest =
    reachG2Wait(Fixed)
      .expect(act(w, "c1").instance == 2 and act(w, "c1").replay == 2 and invariant)
      .then(runSys("p", true, DDefault, DDefault, false))
      .expect(act(w, "c1").sys == [Suspend, Recreate, SupervisorStop("p")]
        and act(w, "c2").sys == [Recreate, SupervisorStop("p")] and w.g.postRestartDecisions == 1)
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").replay == 0 and act(w, "c1").instance == 3
        and act(w, "c1").preRestarts == 1 and act(w, "c1").restarts == 1 and invariant)
      .then(sysStep("c1", true)).then(sysStep("c2", true)).then(sysStep("c2", true))
      .expect(phaseOf("c1") == Closed and act(w, "c1").finalStopInstance == 3
        and phaseOf("c2") == Closed and act(w, "c2").finalStopInstance > 0 and invariant)
      .then(tellRest("c1")).then(tellRest("c2"))
      .expect(w.notices.get(refOf(w, "c1")) == 1 and w.notices.get(refOf(w, "c2")) == 1 and invariant)

  run g2ParentCanDecideAfterReplayTest =
    reachG2Wait(Fixed).then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").instance == 3 and act(w, "c1").sys == [] and w.g.postRestartDecisions == 0)
      .then(runSys("p", true, DDefault, DDefault, false)).then(sysStep("c1", true))
      .expect(act(w, "c1").finalStopInstance == 3 and w.g.postRestartDecisions == 1 and invariant)

  run g2NewStopInterruptingReplayIsDetectedTest =
    reachG2Wait(InterruptRestartReplay).then(runSys("p", true, DDefault, DDefault, false)).then(sysStep("c1", true))
      .expect(not(postRestartStopFollowsReplay) and act(w, "c1").finalStopInstance == 2)

  run g2AllForOneStopMissingSiblingIsDetectedTest =
    reachG2Wait(PostRestartStopsOnlyFailedChild).then(runSys("p", true, DDefault, DDefault, false))
      .expect(not(postRestartStopReachesSiblings) and act(w, "c2").sys == [Recreate])

  action leafPostRestartFails(md: Mode): bool =
    initWith(md, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true)).then(sysStep("c1", false))

  run directPostRestartStopIsDetectedTest =
    leafPostRestartFails(DirectPostRestartStop)
      .expect(not(postRestartStopIsByParent) and phaseOf("c1") == Closed and act(w, "p").sys.length() == 1
        and not(isFailed(act(w, "p").sys.head())))

  run postRestartFailureCanBeRetriedAndFatalSurvivesSuccessTest =
    leafPostRestartFails(Fixed).then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").instance == 3 and act(w, "c1").fatal and act(w, "c1").preRestarts == 1)
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").instance == 4 and act(w, "c1").fatal and act(w, "c1").preRestarts == 1 and invariant)

  // The old incarnation can have the same name, but its Failed must not
  // call the decider, consume restart permission or send a command.
  action queueOldPostRestartFailure: bool = setWorld(sendSys(w, "p", Failed({
    ref: { name: "c1", inc: 1 }, kind: PostRestartFailure,
  })))

  action replaceChildAndDeliverOldFailure(md: Mode): bool =
    initWith(md, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("c1")).then(sysStep("c1", true)).then(tellRest("c1")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true)).then(queueOldPostRestartFailure).then(sysStep("p", true))

  run stalePostRestartUidTakesNoDecisionPermissionOrSendTest =
    replaceChildAndDeliverOldFailure(Fixed)
      .expect(act(w, "c1").inc == 2 and act(w, "c1").sys == [] and w.g.postRestartDecisions == 0
        and w.b.restarts == RESTARTS and invariant)

  run stalePostRestartUidWithoutAChildCheckConsumesPermissionTest =
    replaceChildAndDeliverOldFailure(NoChildCheck)
      .expect(act(w, "c1").inc == 2 and act(w, "c1").sys == [Recreate] and w.g.postRestartDecisions == 1
        and w.b.restarts == RESTARTS - 1)

  run topLevelPostRestartFailureUsesTheGuardiansDefaultStopTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true))
      .then(send("p")).then(receive("p", true, DDefault)).then(runSys("p", false, DDefault, DDefault, false))
      .expect(act(w, "p").fatal and act(w, "p").sys == [SupervisorStop(ROOT)] and w.g.postRestartDecisions == 1)
      .then(sysStep("p", true))
      .expect(act(w, "p").finalStopInstance == 2 and invariant)

  // ---- runs: the fixed design, #335 (the /user guardian goes down) ----------

  // ActorSystemSpec.scala:331-337: Kill to /user stops the guardian. p stops
  // c1 first and then itself (postStop once each), and no top-level actor
  // starts after.
  run aKilledGuardianStopsEveryActorTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(killGuardian)
      .expect(w.guardianDown and act(w, "p").sys == [Terminate] and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and act(w, "c1").sys == [Terminate] and invariant)
      .then(sysStep("c1", true)).then(tellRest("c1")).then(sysStep("p", true)).then(tellRest("p"))
      .expect(phaseOf("p") == Free and phaseOf("c1") == Free and act(w, "p").postStops == 1
        and act(w, "c1").postStops == 1 and settled and invariant)

  // ActorSystemSpec.scala:376-392: the guardian's decider fails on p's own
  // failure (Pekko's Escalate from /user), so the guardian goes down and
  // stops p.
  run aFailingGuardianDeciderStopsTheGuardianTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(send("p")).then(receive("p", true, DEscalate))
      .expect(w.guardianDown and act(w, "p").suspend == 1 and act(w, "p").sys == [Terminate] and invariant)
      .then(sysStep("p", true)).then(tellRest("p"))
      .expect(phaseOf("p") == Free and act(w, "p").postStops == 1 and settled and invariant)

  // The guardian's decider fails on p's failed start: the start is no longer
  // left as it is (stage 4a), the guardian goes down and stops p and the
  // child that p's failure suspended. Nothing is left suspended, so
  // settledMeansResumed holds without leaving anything out.
  run aFailingGuardianDeciderOnAFailedStartStopsItTest =
    initWith(Fixed, false).then(spawn("p")).then(spawn("c1")).then(sysStep("c1", true))
      .then(runSys("p", false, DRestart, DEscalate, false))
      .expect(w.guardianDown and phaseOf("p") == StartFailed and act(w, "p").sys == [Terminate]
        and act(w, "c1").sys == [Suspend] and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(sysStep("c1", true)).then(tellRest("c1"))
      .then(sysStep("p", true)).then(tellRest("p"))
      .expect(phaseOf("p") == Free and phaseOf("c1") == Free and act(w, "p").postStops == 0 and settled and invariant)

  // A top-level actor whose Create waits behind the Terminate of the
  // guardian's stop fails its start: the guardian, already down, keeps the
  // failure aside and decides nothing (its decider would fail again), and
  // the Terminate closes the actor. Pekko: ActorCell.scala:501-519.
  run aFailureUnderADownGuardianIsNotDecidedTest =
    initWith(Fixed, false).then(spawn("p")).then(killGuardian)
      .expect(act(w, "p").sys == [Create, Terminate] and invariant)
      .then(runSys("p", false, DRestart, DEscalate, false))
      .expect(phaseOf("p") == StartFailed and act(w, "p").sys == [Terminate] and w.g.guardianDowns == 1 and invariant)
      .then(sysStep("p", true)).then(tellRest("p"))
      .expect(phaseOf("p") == Free and act(w, "p").postStops == 0 and settled and invariant)

  // Once the guardian is down, no top-level actor starts (Children.scala:313-314),
  // not even in the slot of one that has gone.
  run noTopLevelActorStartsUnderADownGuardianTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(killGuardian).then(sysStep("p", true))
      .then(tellRest("p")).expect(phaseOf("p") == Free and invariant).then(spawn("p")).fail()

  // ---- runs: the mistakes, stage 4a ---------------------------------------

  run closeWithChildrenLosesTheChildsNoticeTest =
    initWith(CloseWithChildren, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(stop("p")).then(sysStep("p", true))
      .expect(not(noCloseBeforeChildren))
      .then(sysStep("c1", true))
      .expect(not(noLostChildTerminated))

  run notifyBeforePostStopTellsTheWatcherTooEarlyTest =
    initWith(NotifyBeforePostStop, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(stop("p")).then(sysStep("p", true))
      .expect(not(noticesAfterTheEnd))

  run watchersFirstLetsTheParentSeeTerminatedFirstTest =
    initWith(WatchersFirst, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(stop("c1")).then(sysStep("c1", true)).then(receive("p", false, DRestart))
      .expect(not(parentLearnsBeforeWatchers))

  run earlyNameReleaseFreesTheNameOfALiveActorTest =
    initWith(EarlyNameRelease, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("g")).then(sysStep("g", true)).then(stop("c1")).then(sysStep("c1", true))
      .expect(not(namesHeldWhileLive))

  run syncStopClosesBeforeTheCreateTest =
    initWith(SyncStop, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(stop("c1"))
      .expect(not(createBeforeTerminate))

  run keepWatchingSendsTerminatedToAStoppingActorTest =
    initWith(KeepWatching, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(stop("p")).then(sysStep("p", true)).then(sysStep("c1", true))
      .then(tellRest("c1"))
      .expect(not(noTerminatedToAStoppingWatcher))

  run noCreationWaitKeepsTheAttemptsChildrenTest =
    initWith(NoCreationWait, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(sysStep("c1", false)).then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(not(retryWithoutTheAttemptsChildren))

  run noRecreationWaitRestartsBeforeTheChildrenGoTest =
    initWith(NoRecreationWait, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("p", true, DRestart, DRestart, true))
      .expect(not(restartAfterStoppedChildren))

  run noTerminateToChildrenWaitsForeverTest =
    initWith(NoTerminateToChildren, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(stop("p")).then(sysStep("p", true))
      .expect(not(waitsEnd))

  run notifyTwiceTellsTheWatcherTwiceTest =
    initWith(NotifyTwice, false).then(spawn("p")).then(sysStep("p", true)).then(stop("p")).then(sysStep("p", true))
      .then(tellRest("p"))
      .expect(not(noticesOnce))

  run keepSuspendedLeavesARestartedActorSuspendedTest =
    initWith(KeepSuspended, false).then(spawn("p")).then(sysStep("p", true)).then(send("p"))
      .then(receive("p", true, DRestart)).then(sysStep("p", true))
      .expect(not(settledMeansResumed))

  // ---- runs: the mistakes, stage 4b ---------------------------------------

  // p fails and does not suspend c1, so c1 receives before p's decision.
  run noSuspendChildrenLetsAChildReceiveUnderAFailedParentTest =
    initWith(NoSuspendChildren, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(send("p")).then(receive("p", true, DRestart)).then(send("c1"))
      .then(receive("c1", false, DRestart))
      .expect(not(noReceiveUnderAFailedParent))

  // p's start failed; c1's Failed is decided at once, without p's instance.
  run noStashWhenFailedDecidesWithoutAnInstanceTest =
    initWith(NoStashWhenFailed, false).then(spawn("p")).then(spawn("c1")).then(sysStep("c1", true)).then(send("c1"))
      .then(receive("c1", true, DRestart)).then(sysStep("p", false)).then(sysStep("p", true))
      .expect(not(decideWithInstance))

  // c1 waits for g in its restart and handles the next Recreate at once: a
  // second restart begins inside the first.
  run noStashWhileWaitingNestsTheRestartTest =
    initWith(NoStashWhileWaiting, true).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("c2")).then(sysStep("c2", true)).then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true))
      .then(runSys("c1", true, DRestart, DRestart, true)).then(sysStep("c2", true)).then(sysStep("c2", true))
      .then(send("c2")).then(receive("c2", true, DRestart)).then(sysStep("p", true))
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(not(recoveryNotNested))

  // Stage 4a's skip: the Recreate is dropped while c1 waits, the Suspend
  // before it is kept and replayed, and nothing resumes c1.
  run dropRecreateWhileWaitingLeavesTheActorSuspendedTest =
    initWith(DropRecreateWhileWaiting, true).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("c2")).then(sysStep("c2", true)).then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true))
      .then(runSys("c1", true, DRestart, DRestart, true)).then(sysStep("c2", true)).then(sysStep("c2", true))
      .then(send("c2")).then(receive("c2", true, DRestart)).then(sysStep("p", true))
      .then(sysStep("c1", true)).then(sysStep("c1", true)).then(sysStep("g", true)).then(sysStep("g", true))
      .then(tellRest("g")).then(sysStep("c1", true)).then(sysStep("c1", true)).then(sysStep("c2", true))
      .expect(not(settledMeansResumed))

  // Stage 4a's guard: the second Recreate finds the failed start undecided
  // and does nothing, so the Suspend before it is never answered.
  run ignoreUndecidedRecreateLeavesTheChildSuspendedTest =
    initWith(IgnoreUndecidedRecreate, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", false)).then(sysStep("p", true)).then(send("p")).then(receive("p", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", false)).then(sysStep("c1", true)).then(sysStep("c1", true))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(not(settledMeansResumed))

  // Stage 4a's form: p's restart keeps c1 but does not recreate it, so the
  // Suspend of p's failure is never answered.
  run noSurvivorRecreateLeavesTheChildSuspendedTest =
    initWith(NoSurvivorRecreate, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(send("p")).then(receive("p", true, DRestart)).then(sysStep("c1", true))
      .then(sysStep("p", true))
      .expect(not(settledMeansResumed))

  // The Failed of c1's first incarnation is decided for its second one,
  // which is not suspended.
  run noChildCheckRecreatesAnUnsuspendedChildTest =
    initWith(NoChildCheck, false).then(spawn("p")).then(spawn("c1")).then(sysStep("c1", true)).then(send("c1"))
      .then(receive("c1", true, DRestart)).then(sysStep("p", false)).then(sysStep("p", true))
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(sysStep("c1", true)).then(tellRest("c1"))
      .then(sysStep("p", true)).then(spawn("c1")).then(sysStep("p", true)).then(sysStep("c1", true))
      .then(sysStep("c1", true))
      .expect(not(recreateReachesASuspendedActor))

  // c2 is created under p while p's failure is unanswered and gets no
  // Suspend, so it receives before the guardian's decision on p.
  run noSuspendInheritanceLetsANewChildReceiveUnderAFailedParentTest =
    initWith(NoSuspendInheritance, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(send("p")).then(receive("p", true, DRestart)).then(spawn("c2"))
      .then(sysStep("c2", true)).then(send("c2")).then(receive("c2", false, DRestart))
      .expect(not(noReceiveUnderAFailedParent))

  // p's faultResume resumes c1 without the cause, so c1 keeps its failure,
  // and g receives under it (ROOT is a function reference parent, as in
  // aResumeAnswersThePerpetratorsFailureTest).
  run resumeWithoutCauseLeavesThePerpetratorFailedTest =
    initWith(ResumeWithoutCause, false).then(rootIsAFunctionRef).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("g")).then(sysStep("g", true)).then(send("c1"))
      .then(receive("c1", true, DRestart)).then(runSys("p", true, DEscalate, DEscalate, false)).then(sysStep("p", true))
      .then(sysStep("g", true)).then(sysStep("c1", true)).then(sysStep("g", true)).then(send("g"))
      .then(receive("g", false, DRestart))
      .expect(not(noReceiveUnderAFailedParent))

  // All-for-one without the Suspend first: c2 runs faultRecreate unsuspended.
  run noSuspendFirstRecreatesAnUnsuspendedSiblingTest =
    initWith(NoSuspendFirst, true).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true)).then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c2", true))
      .expect(not(recreateReachesASuspendedActor))

  // p's decider fails on c1's failed start and p's failure suspends c1 a
  // second time; the one Recreate of p's finishRecreate leaves c1 suspended.
  run suspendThePerpetratorLeavesItSuspendedTest =
    initWith(SuspendThePerpetrator, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", false)).then(runSys("p", true, DEscalate, DRestart, false)).then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Suspend, Recreate])
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(not(settledMeansResumed))

  // Queuing a self-stop is wrong even if replay still finishes in order.
  run postRestartSelfStopAtTheTailIsDetectedTest =
    reachG2Wait(StopAtTheTail)
      .expect(not(postRestartStopIsByParent) and act(w, "c1").sys == [Suspend, Recreate, SelfStopAfterRestart])
      .then(sysStep("c1", true)).then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").finalStopInstance == 3 and w.g.postRestartDecisions == 0 and not(postRestartStopIsByParent))

  // An actor waiting in Creation for the child of its first failed attempt
  // stays in that wait until the child has gone, and then starts again; a
  // Recreate that reaches it inside that wait cannot be made by this model
  // (only a parent outside its steps could send one), so the run pins the
  // wait and its child, and the mistake about it is below.
  run aRecreateWhileWaitingInCreationIsKeptTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(sysStep("c1", false)).then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("p", true))
      .then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WCreation and act(w, "c1").phase == StartFailed and act(w, "c1").children == Set("g"))
      .then(sysStep("g", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").phase == Alive and act(w, "c1").children == Set() and act(w, "c1").wait == WNone)

  // The mistake: a Recreate runs inside a wait instead of being kept aside
  // (shouldStash lets it through for this mode, Creation included). The model
  // puts no Recreate in c1's Creation wait, so here the mode behaves as
  // NoStashWhileWaiting; the run pins the wait.
  run handleRecreateUnderCreationRunsInsideTheWaitTest =
    initWith(HandleRecreateUnderCreation, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(spawn("g")).then(sysStep("c1", false)).then(sysStep("g", true)).then(sysStep("g", true))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WCreation and act(w, "c1").children == Set("g") and act(w, "c1").stash == [])
      .then(sysStep("g", false))
      .expect(act(w, "c1").wait == WCreation and act(w, "c1").phase == StartFailed and act(w, "c1").children == Set("g"))

  // #319, in the shape measured on c6a52e7 (design 11.13.4: the deciding
  // top-level actor, the failing parent and its child all stay suspended).
  // c1 fails in receive and suspends g; p's decision fails on c1's own
  // failure, and p, a child of the guardian, tells nobody. p waits for an
  // answer that never comes, so p, c1 and g stay suspended once nothing is
  // in progress. The fixed design reports p's failure to the guardian, whose
  // decision restarts p (aTopLevelActorTellsTheGuardianWhenItsDeciderFailsTest).
  run untoldEscalationLeavesTheParentSuspendedTest =
    initWith(UntoldEscalation, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("g", true))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .expect(act(w, "p").failed == "c1" and act(w, "p").sys == [] and settled)
      .expect(act(w, "p").suspend == 1 and act(w, "c1").suspend == 1 and act(w, "g").suspend == 1)
      .expect(not(settledMeansResumed))

  // The boundary of the mode: an escalated failure is told, as in c6a52e7
  // (the decider that fails on it is not the child's own). g's start fails,
  // c1's decision fails on it, and p's decision fails on c1's escalation:
  // p tells the guardian, whose Restart puts a Recreate on p's queue.
  run untoldEscalationStillTellsAnEscalatedFailureTest =
    initWith(UntoldEscalation, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("g")).then(sysStep("g", false))
      .then(runSys("c1", true, DEscalate, DRestart, false))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .expect(act(w, "c1").failed == "g" and act(w, "p").failed == "c1" and act(w, "p").sys == [Recreate] and invariant)

  // ---- runs: the mistakes, #335 ----------------------------------------------

  // main before #335: the guardian's failing decider resumes p, which goes on.
  run guardianIgnoresFailureLeavesTheTopLevelActorTest =
    initWith(GuardianIgnoresFailure, false).then(spawn("p")).then(sysStep("p", true)).then(send("p"))
      .then(receive("p", true, DEscalate)).then(sysStep("p", true))
      .expect(w.guardianDown and phaseOf("p") == Alive and settled and not(aDownGuardianLeavesNoActor))

  // A top-level actor starts after the guardian is down.
  run guardianKeepsSpawningStartsATopLevelActorTest =
    initWith(GuardianKeepsSpawning, false).then(spawn("p")).then(sysStep("p", true)).then(killGuardian)
      .then(sysStep("p", true)).then(tellRest("p")).then(spawn("p")).then(sysStep("p", true))
      .expect(phaseOf("p") == Alive and settled and not(aDownGuardianLeavesNoActor))

  // ---- runs: #336, a preRestart that panics --------------------------------

  // A preRestart that panics (under the catcher) does not end the restart:
  // postRestart runs on a new instance, FailedFatally stays unset, and the
  // actor receives again (SupervisorSpec.scala:421-460).
  run aPanickingPreRestartStillRestartsTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(send("p"))
      .then(receive("p", true, DRestart)).then(runSysWith("p", true, DRestart, DRestart, false, false))
      .expect(phaseOf("p") == Alive and act(w, "p").wait == WNone and act(w, "p").suspend == 0
        and act(w, "p").restarts == 1 and not(act(w, "p").fatal) and invariant)
      .then(send("p")).then(receive("p", false, DRestart))
      .expect(invariant)

  // A preRestart that stopped its children and then panicked waits for them
  // (Recreation), as one that returned does (FaultHandling.scala:114).
  run aPanickingPreRestartWaitsForTheChildrenItStoppedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(send("p")).then(receive("p", true, DRestart)).then(runSysWith("p", true, DRestart, DRestart, true, false))
      .expect(act(w, "p").wait == WRecreation and act(w, "p").suspend == 1 and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true)).then(sysStep("p", true))
      .expect(act(w, "p").wait == WNone and act(w, "p").suspend == 0 and act(w, "p").restarts == 1 and invariant)

  // The panic of the first restart's preRestart leaves FailedFatally unset,
  // so the next restart runs preRestart again (dungeon/FaultHandling.scala
  // :104 runs it unless the actor failed fatally).
  run aPanickingPreRestartDoesNotSkipTheNextPreRestartTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(send("p"))
      .then(receive("p", true, DRestart)).then(runSysWith("p", true, DRestart, DRestart, false, false))
      .then(send("p")).then(receive("p", true, DRestart)).then(sysStep("p", true))
      .expect(act(w, "p").preRestarts == 2 and act(w, "p").restarts == 2 and not(act(w, "p").fatal) and settled
        and invariant)

  // The restart ends at the panic: p is left suspended with nothing in progress.
  run preRestartPanicAbortsLeavesTheActorSuspendedTest =
    initWith(PreRestartPanicAborts, false).then(spawn("p")).then(sysStep("p", true)).then(send("p"))
      .then(receive("p", true, DRestart)).then(runSysWith("p", true, DRestart, DRestart, false, false))
      .expect(not(settledMeansResumed))

  // The panic sets FailedFatally: p handles the Recreate of its next failure.
  run preRestartPanicFatalRunsALaterRecreateTest =
    initWith(PreRestartPanicFatal, false).then(spawn("p")).then(sysStep("p", true)).then(send("p"))
      .then(receive("p", true, DRestart)).then(runSysWith("p", true, DRestart, DRestart, false, false))
      .then(send("p")).then(receive("p", true, DRestart)).then(sysStep("p", true))
      .expect(not(preRestartPanicIsNotFatal) and act(w, "p").preRestarts == 1)


  // The guardian decides p's failed start while it is down; its failing
  // decider takes it down a second time.
  run decideUnderADownGuardianGoesDownTwiceTest =
    initWith(DecideUnderADownGuardian, false).then(spawn("p")).then(killGuardian)
      .then(runSys("p", false, DRestart, DEscalate, false))
      .expect(w.g.guardianDowns == 2 and not(guardianGoesDownOnce) and not(noDecisionUnderADownGuardian))

  // ---- runs: who marks a child to die (#347) -------------------------------

  // p, c1 and g are up, c1 is stopped from outside and waits for g, and p
  // fails; the guardian restarts p with a preRestart that keeps the children.
  // A child stopped by anyone but its parent is not waited for: p's restart
  // runs postRestart at once (dungeon/FaultHandling.scala:114), and c1, a
  // survivor, gets the Suspend of p's failure and the Recreate of p's restart
  // while it waits for g in Termination. It is only suspended there, so it
  // takes both (#348): faultSuspend, then faultRecreate's faultResume for an
  // actor that is not normal (:115-117), which leaves the suspend of its
  // terminate and passes the Suspend and the Resume on to g.
  run aChildStoppedFromOutsideIsNotWaitedForTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(sysStep("g", true)).then(stop("c1")).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WTermination and act(w, "p").toDie == Set() and invariant)
      .then(send("p")).then(receive("p", true, DRestart)).then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "p").wait == WNone and act(w, "p").restarts == 1 and isOpen(w, "c1") and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").stash == [] and act(w, "c1").suspend == 1 and act(w, "c1").restarts == 0
        and act(w, "g").sys == [Terminate, Suspend, Resume(false)] and invariant)
      .then(sysStep("g", true)).then(tellRest("g")).then(sysStep("c1", true)).then(tellRest("c1"))
      .then(sysStep("p", true))
      .expect(phaseOf("c1") == Free and phaseOf("g") == Free and act(w, "p").restarts == 1 and settled and invariant)

  // c1 fails and p decides Stop; then p fails and is restarted with a
  // preRestart that keeps the children. A child the parent's decision
  // stopped is waited for: the Stop marks it
  // (actor/FaultHandling.scala:677 through dungeon/Children.scala:132-145),
  // and p's restart that keeps its children runs postRestart only once c1
  // has gone.
  run aChildStoppedByADecisionIsWaitedForTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(sysStep("g", true)).then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DStop, DRestart, false)).then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "p").wait == WRecreation and act(w, "p").toDie == Set("c1") and act(w, "p").restarts == 0
        and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true)).then(sysStep("g", true)).then(sysStep("g", true))
      .then(tellRest("g")).then(sysStep("c1", true)).then(tellRest("c1"))
      .expect(act(w, "p").wait == WRecreation and phaseOf("c1") == Closed and act(w, "p").restarts == 0 and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "p").wait == WNone and act(w, "p").restarts == 1 and settled and invariant)

  // c1 fails and p decides Stop; then p fails and is restarted with a
  // preRestart that keeps the children, and waits in Recreation for c1. Only
  // now is c2 stopped from outside. p goes on waiting for c1 alone: the stop
  // leaves p's toDie as it is (dungeon/Children.scala:133), and p's
  // postRestart runs once c1 has gone, with c2 still on its way down.
  run aChildStoppedFromOutsideDuringTheRestartWaitIsNotWaitedForTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true)).then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DStop, DRestart, false)).then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "p").wait == WRecreation and act(w, "p").toDie == Set("c1") and invariant)
      .then(stop("c2"))
      .expect(act(w, "p").wait == WRecreation and act(w, "p").toDie == Set("c1") and invariant)
      .then(sysStep("c1", true)).then(tellRest("c1")).then(sysStep("p", true))
      .expect(act(w, "p").wait == WNone and act(w, "p").restarts == 1 and isOpen(w, "c2") and invariant)
      .then(sysStep("c2", true)).then(sysStep("c2", true)).then(tellRest("c2")).then(sysStep("p", true))
      .expect(phaseOf("c1") == Free and phaseOf("c2") == Free and act(w, "p").restarts == 1 and settled and invariant)

  run markAnyStopWaitsForAChildStoppedFromOutsideTest =
    initWith(MarkAnyStop, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(sysStep("g", true)).then(stop("c1")).then(sysStep("c1", true))
      .then(send("p")).then(receive("p", true, DRestart)).then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "p").wait == WRecreation and act(w, "p").restarts == 0
        and not(restartWaitsForWhatTheParentStopped))

  run markAnyStopWaitsForAChildStoppedDuringTheRestartWaitTest =
    initWith(MarkAnyStop, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true)).then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DStop, DRestart, false)).then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "p").wait == WRecreation and act(w, "p").toDie == Set("c1") and invariant)
      .then(stop("c2"))
      .expect(act(w, "p").toDie == Set("c1", "c2") and not(restartWaitsForWhatTheParentStopped))

  run unmarkedStopDecisionRestartsBeforeTheStoppedChildHasGoneTest =
    initWith(UnmarkedStopDecision, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(sysStep("g", true)).then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DStop, DRestart, false)).then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "p").wait == WNone and act(w, "p").restarts == 1 and isOpen(w, "c1")
        and not(restartWaitsForWhatTheParentStopped))

  // ---- runs: a Recreate to an actor that stops (#348) ---------------------

  // c1's start fails while it holds g, and c1 is stopped from outside, so it
  // waits for g in Termination with two suspends (the failure's and the
  // terminate's, dungeon/FaultHandling.scala:203). p decides c1's failed
  // start Restart. c1 is only suspended (state 1), so the Recreate reaches
  // faultRecreate, whose first branch (:93-96) is faultCreate for an actor
  // without an instance: it asks g to stop again and puts Creation in place of
  // the Termination (dungeon/Children.scala:181-187). Once g has gone,
  // finishCreate undoes one suspend (:172) and creates c1 again: it stays
  // open and suspended, and does not stop.
  run aFailedStartStoppedFromOutsideIsCreatedAgainTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(runSys("c1", false, DRestart, DRestart, false)).then(stop("c1")).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WTermination and phaseOf("c1") == StartFailed and act(w, "c1").suspend == 2
        and invariant)
      .then(runSys("p", true, DRestart, DRestart, false)).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WCreation and act(w, "c1").undone == 1 and act(w, "c1").stash == [] and invariant)
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true)).then(tellRest("g"))
      .then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").wait == WNone and act(w, "c1").suspend == 1
        and act(w, "c1").postStops == 0 and settled and invariant)

  // The same order under StashWhileTerminating (main before #348): c1 keeps
  // the Recreate aside in Termination and drops it as it closes.
  run stashWhileTerminatingDropsTheRecreateTest =
    initWith(StashWhileTerminating, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(runSys("c1", false, DRestart, DRestart, false)).then(stop("c1")).then(sysStep("c1", true))
      .then(runSys("p", true, DRestart, DRestart, false)).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WTermination and act(w, "c1").stash == [Recreate]
        and not(terminationKeepsOnlyFailed))

  // #347 and #348 together (the condition (2) of design 11.13.24): p fails
  // and is restarted with a preRestart that keeps the children, while c1,
  // whose start failed, waits for g in Termination after a stop from outside,
  // and p has not decided c1's failure yet. p's restart sends c1 the Recreate
  // of a survivor (dungeon/FaultHandling.scala:293-297), which undoes c1's
  // stop, and then decides c1's Failed. A Stop (the default decider) puts a
  // Terminate behind that Recreate, which puts Termination back in place of
  // the Creation before g has gone (:200-205), so c1 stops as it would have:
  // once g has gone, c1 closes without a second start (G1 of design 11.13.24).
  run aSurvivorThatFailedToStartIsStoppedByTheDecisionTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("c1", false, DRestart, DRestart, false)).then(stop("c1"))
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WTermination and act(w, "c1").suspend == 3 and act(w, "p").toDie == Set()
        and invariant)
      .then(runSys("p", true, DRestart, DRestart, false)).then(runSys("p", true, DStop, DRestart, false))
      .expect(act(w, "p").restarts == 1 and act(w, "c1").sys == [Recreate, Terminate] and invariant)
      .then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WCreation and act(w, "c1").undone == 1 and invariant)
      .then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WTermination and act(w, "c1").suspend == 4 and invariant)
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true))
      .then(tellRest("g")).then(sysStep("c1", true))
      .expect(phaseOf("c1") == Closed and act(w, "c1").postStops == 0 and phaseOf("g") == Free and invariant)

  // The same order with a Restart: the decision's Recreate waits in c1's
  // Creation (state 2), c1 is created again once g has gone, and the kept
  // Recreate then restarts it. c1 stays open and suspended.
  run aSurvivorThatFailedToStartIsCreatedAgainAndRestartedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("c1", false, DRestart, DRestart, false)).then(stop("c1"))
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .then(runSys("p", true, DRestart, DRestart, false)).then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "c1").sys == [Recreate, Recreate] and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WCreation and act(w, "c1").stash == [Recreate] and invariant)
      .expect(act(w, "g").sys == [Create, Suspend, Suspend, Terminate, Terminate])
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true))
      .then(tellRest("g")).then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").sys == [Recreate] and act(w, "c1").stash == [] and invariant)
      .then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").restarts == 1 and act(w, "c1").suspend == 1
        and act(w, "c1").undone == 1 and act(w, "c1").wait == WNone and invariant)

  // RestartWhileTerminating: c1 has an instance and waits for g in
  // Termination; the Recreate of p's restart restarts it.
  run restartWhileTerminatingRestartsAStoppingChildTest =
    initWith(RestartWhileTerminating, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("g")).then(sysStep("g", true)).then(stop("c1")).then(sysStep("c1", true))
      .then(send("p")).then(receive("p", true, DRestart)).then(runSys("p", true, DRestart, DRestart, false))
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(not(noRestartWhileTerminating))

  // The condition (3) of design 11.13.24: a parent that stops resumes its
  // children. c1's start fails while it holds g, and p is asked to stop with
  // c1's Failed still before the Terminate on p's queue. p's decider fails on
  // that Failed (escalation; in Rust, a receive that stops its own actor and
  // then panics puts the Terminate before the Recreate the same way), and the
  // guardian restarts p. p stops first (Termination, which asks c1 to stop),
  // then takes the Recreate in state 1: faultRecreate's faultResume
  // (dungeon/FaultHandling.scala:115-117) resumes c1 without the cause
  // (dungeon/Children.scala:216-222), and c1, which has no instance, turns the
  // Resume into faultCreate (:137-140). c1 is created again and never ends
  // while nobody stops it again, so p's stop does not finish (measured in
  // Pekko v2.0.0; the next run stops p again).
  run aStoppingParentsResumeCreatesAFailedStartAgainTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(runSys("c1", false, DRestart, DRestart, false)).then(stop("p"))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .expect(act(w, "p").sys == [Terminate, Recreate] and invariant)
      .then(sysStep("p", true)).then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and act(w, "p").toDie == Set("c1")
        and act(w, "c1").sys == [Terminate, Resume(false)] and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WCreation and act(w, "c1").undone == 1 and invariant)
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true)).then(tellRest("g"))
      .then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").suspend == 1 and act(w, "p").wait == WTermination
        and isOpen(w, "p") and settled and invariant)

  // After the run above, p is stopped again. p already stops, and its
  // terminate asks every child to stop again (dungeon/FaultHandling.scala
  // :188) without adding a suspend (:198-205), so c1, created again and
  // without a child, finishes at once (:200-210), and p finishes on c1's
  // notice. Measured in Pekko v2.0.0 (design 11.13.24, R4): c1:post_stop,
  // then p:post_stop.
  run aStuckParentStoppedAgainEndsTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(runSys("c1", false, DRestart, DRestart, false)).then(stop("p"))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .then(sysStep("p", true)).then(sysStep("p", true))
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true)).then(tellRest("g"))
      .then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "p").wait == WTermination and settled and invariant)
      .then(stop("p")).then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Terminate] and act(w, "p").suspend == 1
        and act(w, "c1").stoppedSinceUndo and invariant)
      .then(sysStep("c1", true)).then(tellRest("c1")).then(sysStep("p", true)).then(tellRest("p"))
      .expect(phaseOf("c1") == Free and phaseOf("p") == Free and act(w, "c1").postStops == 1
        and act(w, "p").postStops == 1 and settled and invariant)

  // NoRestopWhileTerminating (main before #348): the second Terminate does
  // nothing, so p and c1 stay open after the stop.
  run noRestopWhileTerminatingLeavesTheStuckParentTest =
    initWith(NoRestopWhileTerminating, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(runSys("c1", false, DRestart, DRestart, false)).then(stop("p"))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .then(sysStep("p", true)).then(sysStep("p", true))
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true)).then(tellRest("g"))
      .then(sysStep("c1", true))
      .then(stop("p")).then(sysStep("p", true))
      .expect(act(w, "c1").sys == [] and isOpen(w, "c1") and isOpen(w, "p") and settled
        and not(aStopAfterAnUndoEnds))

  // ---- runs: stale Failed envelope & setFailed on terminate (#490) ---------

  // Pekko FaultHandling.scala:306, 220-225, 334-340: handleFailure leaves
  // Envelope(Failed, c1) in p.currentMessage; when c2 later terminates and
  // p's handleChildTerminated hook fails, handleInvokeFailure skips Suspend
  // for c1 (setting failed = c1). c1 can still receive while p is failed, and
  // p's restart sends Recreate to an unsuspended c1. c1's faultRecreate runs
  // preRestart and clearActorFields, and its assert (FH113) fails: the
  // AssertionError is c1's own failure (ActorCell.scala:542-543), so c1
  // suspends itself, keeps its instance (clearActorFields leaves `actor`
  // set, ActorCell.scala:737-740) and tells p. p's Restart then reaches a
  // suspended c1, which runs preRestart again and restarts (#1150).
  run aStaleFailedEnvelopeSkipsSuspendAndRecreatesUnsuspendedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(act(w, "p").staleFailed == "c1" and act(w, "c1").suspend == 0 and invariant)
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DRestart, false, false))
      .expect(act(w, "p").failed == "c1" and act(w, "c1").sys == [] and act(w, "c1").suspend == 0
        and w.g.staleFailedSkipped == Set(refOf(w, "c1")) and act(w, "p").sys == [Recreate] and invariant)
      .then(send("c1")).then(receive("c1", false, DRestart))
      .expect(w.g.receivedUnderAFailedParent and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Recreate] and act(w, "c1").suspend == 0 and act(w, "p").staleFailed == ""
        and invariant)
      .then(sysStep("c1", true))
      .expect(w.unwinding == "c1" and act(w, "c1").preRestarts == 2 and act(w, "c1").suspend == 0
        and act(w, "p").sys == [] and invariant)
      .then(unwind("c1", DRestart))
      .expect(w.g.recreateReachedUnsuspended and not(w.g.recreatedUnsuspended) and act(w, "c1").inst
        and act(w, "c1").preRestarts == 2 and act(w, "c1").restarts == 1 and act(w, "c1").suspend == 1
        and act(w, "c1").failed == "c1"
        and act(w, "p").sys == [Failed({ ref: refOf(w, "c1"), kind: NonExceptionFailure })] and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Recreate] and invariant)
      .then(sysStep("c1", true))
      .expect(act(w, "c1").preRestarts == 3 and act(w, "c1").restarts == 2 and act(w, "c1").suspend == 0
        and act(w, "c1").failed == "" and settled and invariant)

  // The run above up to c1's failure, decided by the default deciders: the
  // AssertionError is not an Exception, so p's defaultDecider escalates it
  // (actor/FaultHandling.scala:218-223, :308, :371), p's failure keeps the
  // cause (dungeon/FaultHandling.scala:313-314, 226-234), and the /user
  // guardian escalates it too and goes down.
  run aNonExceptionFailureEscalatesByDefaultTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DRestart, false, false))
      .then(send("c1")).then(receive("c1", false, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(unwind("c1", DRestart))
      .then(runSys("p", true, DDefault, DDefault, false))
      .expect(w.guardianDown and act(w, "p").failed == "c1" and act(w, "c1").restarts == 1 and invariant)

  // The run above up to c1's throw, in fraktor's release build before #1150
  // (assertBugGoesOnRestarting): the restart that reaches the unsuspended c1
  // goes on to finishRecreate, so c1 restarts once with no failure told to
  // p, and the resume of finishRecreate answers no suspend.
  run assertBugGoesOnRestartingTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DRestart, false, false))
      .then(send("c1")).then(receive("c1", false, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(assertBugGoesOnRestarting("c1"))
      .expect(act(w, "c1").preRestarts == 2 and act(w, "c1").restarts == 2 and act(w, "p").sys == []
        and not(recreateWhileSuspended) and not(sysFailureReachesTheSupervisor) and not(invariant))

  // The same run in fraktor's debug build before #1150
  // (unwindBugEndsTheProcess): the debug_assert! panic ends the process, so
  // c1 is left unsuspended and p never learns of its failure.
  run unwindBugEndsTheProcessTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DRestart, false, false))
      .then(send("c1")).then(receive("c1", false, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(unwindBugEndsTheProcess("c1"))
      .expect(act(w, "c1").suspend == 0 and act(w, "c1").failed == "" and act(w, "p").sys == []
        and not(sysFailureReachesTheSupervisor) and not(invariant))

  // ResumeSiblings: aResumeAnswersOnlyTheFailedChildTest, where p's Resume
  // for c1 also wakes c2, whose own failure still waits for p. The Recreate
  // that answers c2's failure then reaches an unsuspended c2, whose
  // faultRecreate fails on the assert (dungeon/FaultHandling.scala:113) and
  // tells p instead of restarting.
  run resumeSiblingsWakesASiblingThatWaitsForItsDecisionTest =
    initWith(ResumeSiblings, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(send("c2")).then(receive("c2", true, DRestart))
      .then(runSys("p", true, DResume, DRestart, false))
      .expect(act(w, "c2").sys == [Resume(true)])
      .then(runSys("p", true, DRestart, DRestart, false)).then(sysStep("c1", true)).then(sysStep("c2", true))
      .expect(act(w, "c2").suspend == 0 and act(w, "c2").failed == "")
      .then(sysStep("c2", true)).then(unwind("c2", DRestart))
      .expect(act(w, "c2").restarts == 0 and act(w, "c2").failed == "c2"
        and act(w, "p").sys.select(isFailed).length() == 1 and not(recreateReachesASuspendedActor))

  // aStaleFailedEnvelopeSkipsSuspendAndRecreatesUnsuspendedTest up to p's
  // failure, where the guardian stops p instead of restarting it, so no
  // Recreate reaches the unsuspended c1. p's failure names c1, which the
  // stale Failed envelope leaves unsuspended, and c1 can still be sent to.
  run aStaleFailedEnvelopeSkipsTheOldChildsSuspendTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DStop, false, false))
      .expect(act(w, "p").failed == "c1" and act(w, "c1").sys == [] and act(w, "c1").suspend == 0
        and w.g.staleFailedSkipped == Set(refOf(w, "c1")) and invariant)
      .then(send("c1"))

  // Contrast with IgnoreStaleFailedEnvelope (fraktor before #482): p ignores
  // the stale Failed envelope, sets failed = p, suspends c1, and c1 is
  // suspended when Recreate arrives (fails under Fixed in controls).
  run ignoreStaleFailedEnvelopeSuspendsTheOldChildTest =
    initWith(IgnoreStaleFailedEnvelope, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DRestart, false, false))
      .expect(act(w, "p").failed == "p" and act(w, "c1").sys == [Suspend])
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(not(w.g.recreateReachedUnsuspended) and act(w, "c1").restarts == 2 and settled and invariant)

  // Pekko FaultHandling.scala:79-82, 198-205: entering WTermination sets
  // failed = self and overwrites a prior FailedRef(c1), so a subsequent
  // handleChildTerminated hook failure sees isFailed == true and does not
  // skip Suspend for c1 via the stale Failed envelope.
  run enteringTerminationSetsFailedSelfAndOverwritesPriorFailedRefTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DEscalate, DStop, false))
      .expect(act(w, "p").failed == "c1" and act(w, "p").staleFailed == "c1" and act(w, "p").sys == [Terminate]
        and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and act(w, "p").failed == "p" and invariant)
      .then(sysStep("c2", true)).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DStop, false, false))
      .expect(act(w, "p").failed == "p" and w.g.staleFailedSkipped == Set() and invariant)

  // Pekko FaultHandling.scala:79-82, 205: entering WTermination preserves
  // FailedFatally (never sets FailedRef(self) alongside fatal).
  run enteringTerminationPreservesFailedFatallyTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(send("p")).then(receive("p", true, DDefault))
      .then(runSys("p", false, DDefault, DDefault, false))
      .expect(act(w, "p").fatal and act(w, "p").failed == "" and act(w, "p").sys == [SupervisorStop(ROOT)]
        and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and act(w, "p").fatal and act(w, "p").failed == ""
        and fatalExcludesFailed and terminatingMarksSelfFailed and invariant)

  // Contrast with NoSetFailedOnTerminate (fraktor before #486): entering
  // WTermination leaves failed == "" and violates terminatingMarksSelfFailed.
  run noSetFailedOnTerminateLeavesFailedUnsetTest =
    initWith(NoSetFailedOnTerminate, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("p")).then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and act(w, "p").failed == "" and not(terminatingMarksSelfFailed))

  // Pekko FaultHandling.scala:220-226, Children.scala:209-214: suspendChildren
  // compares ActorRef (name + uid), so a stale Failed envelope from an older
  // incarnation of c1 does not skip Suspend for a newer incarnation of c1.
  run staleFailedEnvelopeDoesNotSkipNewIncarnationTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DStop, DRestart, false))
      .then(sysStep("c1", true)).then(tellRest("c1"))
      .then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .expect(act(w, "p").staleFailed == "c1" and act(w, "p").staleFailedInc == 1 and act(w, "c1").inc == 2 and invariant)
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DRestart, false, false))
      .expect(act(w, "p").failed == "p" and act(w, "c1").sys == [Suspend]
        and w.g.staleFailedSkipped == Set() and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(not(w.g.recreateReachedUnsuspended) and act(w, "c1").restarts == 1 and act(w, "c1").suspend == 0 and invariant)

  // #1222: p's children are spawned c2 first, then c1. p's failure suspends
  // them (handleInvokeFailure's suspendChildren, dungeon/Children.scala:
  // 209-214, FaultHandling.scala:225) and p's restart recreates the ones it
  // keeps (finishRecreate's survivors, dungeon/FaultHandling.scala:279-293),
  // both by name, as Pekko's TreeMap of the children walks them. The run
  // ends with each Recreate pending, so the replay steps the actors and sees
  // the order in which the sends reserve the children's mailboxes.
  run childSuspendAndRecreateGoByNameTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c2")).then(sysStep("c2", true))
      .then(spawn("c1")).then(sysStep("c1", true)).then(send("p")).then(receive("p", true, DRestart))
      .expect(w.g.childSends == [["c1", "c2"]] and act(w, "c1").sys == [Suspend] and act(w, "c2").sys == [Suspend]
        and act(w, "p").sys == [Recreate] and invariant)
      .then(sysStep("c1", true)).then(sysStep("c2", true)).then(sysStep("p", true))
      .expect(w.g.childSends == [["c1", "c2"], ["c1", "c2"]] and act(w, "c1").sys == [Recreate]
        and act(w, "c2").sys == [Recreate] and act(w, "p").restarts == 1 and invariant)

  // #1222: as above, under a function reference parent whose failing decider
  // resumes p; p's faultResume resumes its children by name
  // (resumeChildren, dungeon/Children.scala:216-222, FaultHandling.scala:151).
  // The replay leaves this run out: the system answers the function
  // reference's decision inside p's failing run, so p's Resume reaches the
  // children while the runs their Suspend reserved still wait, and the order
  // of the second send does not show.
  run childResumeGoesByNameTest =
    initWith(Fixed, false).then(rootIsAFunctionRef).then(spawn("p")).then(sysStep("p", true)).then(spawn("c2"))
      .then(sysStep("c2", true)).then(spawn("c1")).then(sysStep("c1", true)).then(send("p"))
      .then(receive("p", true, DEscalate))
      .expect(w.g.childSends == [["c1", "c2"]] and act(w, "p").sys == [Resume(true)] and invariant)
      .then(sysStep("c1", true)).then(sysStep("c2", true)).then(sysStep("p", true))
      .expect(w.g.childSends == [["c1", "c2"], ["c1", "c2"]] and act(w, "c1").sys == [Resume(false)]
        and act(w, "c2").sys == [Resume(false)] and invariant)

  // CreationOrderChildren: childSuspendAndRecreateGoByNameTest, where p's
  // failure suspends c2 before c1.
  run creationOrderChildrenSuspendsTheOlderChildFirstTest =
    initWith(CreationOrderChildren, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c2"))
      .then(sysStep("c2", true)).then(spawn("c1")).then(sysStep("c1", true)).then(send("p"))
      .then(receive("p", true, DRestart))
      .expect(w.g.childSends == [["c2", "c1"]] and not(childSendsGoByName))

  // #1230: p's children are spawned c2 first, then c1. p's stop asks them to
  // stop by name (terminate's children.foreach(stop), dungeon/
  // FaultHandling.scala:188), as Pekko's TreeMap of the children walks them.
  // The run ends with each Terminate pending, so the replay steps the actors
  // and sees the order in which the sends reserve the children's mailboxes.
  run childTerminateGoesByNameTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c2")).then(sysStep("c2", true))
      .then(spawn("c1")).then(sysStep("c1", true)).then(stop("p")).then(sysStep("p", true))
      .expect(w.g.childSends == [["c1", "c2"]] and act(w, "c1").sys == [Terminate] and act(w, "c2").sys == [Terminate]
        and act(w, "p").wait == WTermination and invariant)

  // #1230: as above, for the retried start of p, whose failed attempt
  // spawned c2 and then c1. faultCreate asks them to stop by name
  // (dungeon/FaultHandling.scala:166).
  run childTerminateOfARetriedStartGoesByNameTest =
    initWith(Fixed, false).then(spawn("p")).then(spawn("c2")).then(spawn("c1"))
      .then(runSys("p", false, DRestart, DRestart, false))
      .expect(phaseOf("p") == StartFailed and act(w, "p").sys == [Recreate] and act(w, "c1").sys == [Create, Suspend]
        and act(w, "c2").sys == [Create, Suspend] and invariant)
      .then(sysStep("c2", true)).then(sysStep("c2", true)).then(sysStep("c1", true)).then(sysStep("c1", true))
      .then(sysStep("p", true))
      .expect(w.g.childSends == [["c1", "c2"]] and act(w, "c1").sys == [Terminate]
        and act(w, "c2").sys == [Terminate] and act(w, "p").wait == WCreation and invariant)

  // CreationOrderTerminate: childTerminateGoesByNameTest, where p's stop
  // asks c2 to stop before c1.
  run creationOrderTerminateStopsTheOlderChildFirstTest =
    initWith(CreationOrderTerminate, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c2"))
      .then(sysStep("c2", true)).then(spawn("c1")).then(sysStep("c1", true)).then(stop("p")).then(sysStep("p", true))
      .expect(w.g.childSends == [["c2", "c1"]] and not(childSendsGoByName))

  // ---- runs: #1542 supervision gaps (SupervisorTreeSpec, SupervisorMiscSpec L143, ActorLifeCycleSpec L132) ----

  // #1542 (SupervisorTreeSpec.scala:17-50): 3-level tree p -> c1 -> g.
  // Killing middle actor c1 suspends c1 and g; p decides Restart; c1 restarts
  // (keeping g) and finishRecreate sends Recreate to g; g restarts and both
  // settle unsuspended.
  run threeLevelMiddleKillRestartsChildChainTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .expect(act(w, "c1").suspend == 1 and act(w, "g").sys == [Suspend] and invariant)
      .then(sysStep("g", true))
      .expect(act(w, "g").suspend == 1 and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Recreate] and invariant)
      .then(sysStep("c1", true))
      .expect(act(w, "c1").restarts == 1 and act(w, "c1").suspend == 0 and act(w, "g").sys == [Recreate] and invariant)
      .then(sysStep("g", true))
      .expect(and {
        invariant,
        settled,
        phaseOf("p") == Alive,
        phaseOf("c1") == Alive,
        phaseOf("g") == Alive,
        act(w, "p").restarts == 0,
        act(w, "c1").restarts == 1,
        act(w, "g").restarts == 1,
        act(w, "c1").suspend == 0,
        act(w, "g").suspend == 0,
      })

  // #1542 negative control for SupervisorTreeSpec: NoSurvivorRecreate omits
  // restarting surviving child g when middle c1 restarts, leaving g suspended.
  run threeLevelMiddleKillNoSurvivorRecreateTest =
    initWith(NoSurvivorRecreate, false).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("g", true))
      .then(sysStep("p", true))
      .then(sysStep("c1", true))
      .expect(settled and act(w, "c1").restarts == 1 and act(w, "g").restarts == 0
        and act(w, "g").suspend == 1 and not(settledMeansResumed) and not(invariant))

  // #1542 (SupervisorMiscSpec.scala:143-162): after child c1 terminates and p
  // handles ChildTerm(c1), c1's name is already released so p can immediately
  // recreate a new child with the same name (inc 2).
  run recreateSameNameChildInHandleChildTerminatedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("c1")).then(sysStep("c1", true)).then(tellRest("c1"))
      .then(sysStep("p", true))
      .expect(phaseOf("c1") == Free and not(act(w, "p").children.contains("c1")) and invariant)
      .then(spawn("c1")).then(sysStep("c1", true))
      .expect(and {
        invariant,
        settled,
        phaseOf("c1") == Alive,
        act(w, "c1").inc == 2,
        act(w, "p").children.contains("c1"),
      })

  // #1542 negative control for SupervisorMiscSpec L143: spawning a child while
  // the parent is terminating (WTermination) violates noSpawnWhileTerminating.
  run spawnWhileTerminatingViolatesInvariantTest =
    initWith(SpawnWhileTerminating, false).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("p")).then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and invariant)
      .then(spawn("c2"))
      .expect(not(noSpawnWhileTerminating) and not(invariant))

  // #1542 (ActorLifeCycleSpec.scala:132-140, dungeon/FaultHandling.scala:254-257):
  // when postStop throws, Pekko catches it, logs an Error event, and still
  // completes finishTerminate (closes mailbox, notifies parent and watchers).
  run postStopFailureLogsErrorAndCompletesTerminateTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true))
      .then(stop("p")).then(runSysPostStopFail("p")).then(tellRest("p"))
      .expect(and {
        invariant,
        settled,
        phaseOf("p") == Free,
        act(w, "p").postStops == 1,
        w.g.postStopFailures == 1,
        w.g.postStopErrorsLogged == 1,
        not(w.g.postStopFailureLeftOpen),
      })

  // #1542 negative control for ActorLifeCycleSpec L132: swallowing postStop
  // exceptions without logging violates postStopFailuresAreLogged.
  run postStopFailureUnloggedViolatesInvariantTest =
    initWith(PostStopFailureUnlogged, false).then(spawn("p")).then(sysStep("p", true))
      .then(stop("p")).then(runSysPostStopFail("p"))
      .expect(w.g.postStopFailures == 1 and w.g.postStopErrorsLogged == 0
        and not(postStopFailuresAreLogged) and not(invariant))

  // #1542 negative control for ActorLifeCycleSpec L132: letting postStop
  // failure abort finishTerminate leaves the actor open and violates
  // postStopFailureStillTerminates.
  run postStopFailureAbortsTerminateViolatesInvariantTest =
    initWith(PostStopFailureAbortsTerminate, false).then(spawn("p")).then(sysStep("p", true))
      .then(stop("p")).then(runSysPostStopFail("p"))
      .expect(phaseOf("p") == Alive and w.g.postStopFailureLeftOpen
        and not(postStopFailureStillTerminates) and not(invariant))
}
