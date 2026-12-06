// SPDX-License-Identifier: Apache-2.0
//
// The coordinated shutdown wired to its actor system (#1261), from Pekko
// v2.0.0: `ActorSystemImpl.terminate` and `finalTerminate`
// (actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1148),
// `initPhaseActorSystemTerminate` and `addActorTerminationTask`
// (actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:238-276
// and 648-656).
//
// One system with the default phases. `before-actor-system-terminate` may
// hold an actor termination task that waits for one live actor; the last
// phase, `actor-system-terminate`, terminates the system. `terminate` runs the
// shutdown with ActorSystemTerminateReason when run-by-actor-system-terminate
// is on and terminates the system directly when it is off. A run started with
// another reason ends the system in the same way. Ending the system directly
// stops its actors, so a run that waits for one of them then ends.
//
// `Unwired` stands for the code before #1261: `terminate` ended the system
// directly and a run never ended it. Its run shows the invariant breaking, and
// the Rust replay of its trace is the negative control.
module coordinated_shutdown_system {
  type Reason = NoReason | TerminateReason | CustomReason
  type Mode = Wired | Unwired

  type System = {
    mode: Mode,
    runByTerminate: bool,
    waitsForActor: bool,
    actorAlive: bool,
    reason: Reason,
    terminated: bool,
    runDone: bool,
  }

  var system: System

  pure def started(s: System): bool = s.reason != NoReason

  // The run has opened its phases: it ends, and ends the system, once no
  // task waits.
  pure def settle(s: System): System =
    if (s.mode == Wired and started(s) and not(s.waitsForActor and s.actorAlive))
      { ...s, terminated: true, runDone: true }
    else if (s.mode == Unwired and started(s))
      { ...s, runDone: not(s.waitsForActor and s.actorAlive) }
    else s

  pure def startRun(s: System, reason: Reason): System =
    settle(if (started(s)) s else { ...s, reason: reason })

  action initWith(runByTerminate: bool, waitsForActor: bool, mode: Mode): bool =
    system' = {
      mode: mode,
      runByTerminate: runByTerminate,
      waitsForActor: waitsForActor,
      actorAlive: true,
      reason: NoReason,
      terminated: false,
      runDone: false,
    }

  action initWaiting = initWith(true, true, Wired)
  action initNoTask = initWith(true, false, Wired)
  action initNotRunByTerminate = initWith(false, true, Wired)
  action initUnwired = initWith(true, false, Unwired)

  action terminate = all {
    not(system.terminated),
    system' = if (system.mode == Wired and system.runByTerminate) startRun(system, TerminateReason)
      // Ending the system directly stops its actors, the waited one too.
      else settle({ ...system, terminated: true, actorAlive: false }),
  }

  action runCustom = all {
    not(system.terminated),
    system' = startRun(system, CustomReason),
  }

  action stopActor = all {
    system.actorAlive,
    not(system.terminated),
    system' = settle({ ...system, actorAlive: false }),
  }

  // An ended system stays as it is.
  action idle = all {
    system.terminated,
    system' = system,
  }

  action step = any { terminate, runCustom, stopActor, idle }

  action init = any { initWaiting, initNoTask, initNotRunByTerminate }

  val invariant = all {
    // A run that has ended has ended its system (terminate-actor-system=on).
    system.runDone implies system.terminated,
    // A run waits for the actor its task names.
    (system.runDone and system.waitsForActor) implies not(system.actorAlive),
    // Wired to terminate, the system ends only through a run.
    (system.terminated and system.runByTerminate) implies started(system),
    // Not wired to terminate, terminating alone runs no shutdown.
    not(system.runByTerminate) implies system.reason != TerminateReason,
  }

  run terminateWaitsForTheActorTest =
    initWaiting
      .then(terminate).expect(system.reason == TerminateReason and not(system.terminated) and invariant)
      .then(stopActor).expect(system.terminated and system.runDone and invariant)

  run terminateWithoutTasksTest =
    initNoTask
      .then(terminate).expect(system.reason == TerminateReason and system.runDone and invariant)

  run runEndsTheSystemTest =
    initWaiting
      .then(runCustom).expect(system.reason == CustomReason and not(system.terminated) and invariant)
      .then(terminate).expect(system.reason == CustomReason and not(system.terminated) and invariant)
      .then(stopActor).expect(system.reason == CustomReason and system.terminated and invariant)

  run notRunByTerminateTest =
    initNotRunByTerminate
      .then(terminate).expect(system.reason == NoReason and system.terminated and invariant)

  run terminateDirectlyWhileARunWaitsTest =
    initNotRunByTerminate
      .then(runCustom).expect(system.reason == CustomReason and not(system.runDone) and invariant)
      .then(terminate).expect(system.terminated and system.runDone and invariant)

  run unwiredTest =
    initUnwired
      .then(runCustom).expect(system.runDone and not(system.terminated) and not(invariant))
}
