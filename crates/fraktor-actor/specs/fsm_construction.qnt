// FSM construction (crates/fraktor-actor-kernel/src/kernel/actor/fsm_construction.rs).
//
// The model of what Pekko v2.0.0's FSM subclass does in its constructor
// that #1209 and #1426 port (FSM.scala 553, 593, 611, 679-680, 690-701,
// 886-888, 933-946). The constructor may start and cancel named timers,
// register the termination handler, and call `initialize()`, in any
// order. `initialize()` decides at the call: when the initial state has
// no state function, `terminate` records a failure, ends the timers
// started so far, and calls the handler registered so far; a handler
// registered later is never called, as the recorded reason makes the
// `postStop` that follows do nothing. Timers started in the constructor
// reach the scheduler whether or not `initialize()` is called.
//
// The building phase has no actor. `start` creates it (the constructor
// runs, then `preStart`); `stop` stops it. The compared state is the
// phase, the handler calls as (handler version, reason), and the timers
// the running actor has registered with the scheduler.
//
// Reasons: 0 none, 2 Shutdown, 3 Failure.
module fsm_construction {
  // 0 building, 1 running, 2 stopped.
  var phase: int
  // The timers the constructor has in its table.
  var table: Set[str]
  // The timers the running actor has registered with the scheduler.
  var registered: Set[str]
  // The version of the handler `onTermination` holds now (0: none).
  var handler: int
  // The handler `initialize()` called for a missing state (0: none), and
  // whether that call is still to be made when the actor starts.
  var heardBy: int
  var failedAtInitialize: bool
  var initialized: bool
  var reason: int
  // Each handler call, as (handler version, reason).
  var calls: List[(int, int)]

  pure val BUILDING = 0
  pure val RUNNING = 1
  pure val STOPPED = 2
  pure val NONE = 0
  pure val SHUTDOWN = 2
  pure val FAILURE = 3
  pure val MAX_HANDLER = 2

  action init = all {
    phase' = BUILDING,
    table' = Set(),
    registered' = Set(),
    handler' = 0,
    heardBy' = 0,
    failedAtInitialize' = false,
    initialized' = false,
    reason' = NONE,
    calls' = List(),
  }

  action unchangedExcept(t: Set[str], h: int): bool = all {
    phase' = phase,
    table' = t,
    registered' = registered,
    handler' = h,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    calls' = calls,
  }

  action startTimer(name: str): bool = all { phase == BUILDING, unchangedExcept(table.union(Set(name)), handler) }
  action startT = startTimer("T")
  action startU = startTimer("U")
  action cancelT = all { phase == BUILDING, unchangedExcept(table.exclude(Set("T")), handler) }
  action register = all { phase == BUILDING, handler < MAX_HANDLER, unchangedExcept(table, handler + 1) }

  // `initialize()` with the initial state present: the transition runs when
  // the actor starts.
  action initPresent = all {
    phase == BUILDING,
    not(initialized),
    phase' = phase,
    table' = table,
    registered' = registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = false,
    initialized' = true,
    reason' = reason,
    calls' = calls,
  }

  // `initialize()` with the initial state missing: `terminate` at the call.
  action initMissing = all {
    phase == BUILDING,
    not(initialized),
    phase' = phase,
    table' = Set(),
    registered' = registered,
    handler' = handler,
    heardBy' = handler,
    failedAtInitialize' = true,
    initialized' = true,
    reason' = FAILURE,
    calls' = calls,
  }

  // The actor starts: the timers of the table reach the scheduler, and the
  // handler `initialize()` found is called for a missing state.
  action start = all {
    phase == BUILDING,
    phase' = RUNNING,
    table' = table,
    registered' = table,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    calls' = if (failedAtInitialize and heardBy > 0) calls.append((heardBy, FAILURE)) else calls,
  }

  // A stop from outside: `postStop` runs `terminate` with `Shutdown`, which
  // does nothing when a reason is recorded.
  action stop = all {
    phase == RUNNING,
    phase' = STOPPED,
    table' = Set(),
    registered' = Set(),
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = if (reason == NONE) SHUTDOWN else reason,
    calls' = if (reason == NONE and handler > 0) calls.append((handler, SHUTDOWN)) else calls,
  }

  // Defects the replay must reject (the behaviour before #1209 and #1426).

  // The handler that hears a missing initial state is the one held when the
  // actor starts, not the one held at `initialize()`.
  action startBugLateHandler = all {
    phase == BUILDING,
    phase' = RUNNING,
    table' = table,
    registered' = table,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    calls' = if (failedAtInitialize and handler > 0) calls.append((handler, FAILURE)) else calls,
  }

  // A machine whose constructor did not call `initialize()` never reflects
  // its timers into the scheduler.
  action startBugNeedsInitialize = all {
    phase == BUILDING,
    phase' = RUNNING,
    table' = table,
    registered' = if (initialized) table else Set(),
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    calls' = if (failedAtInitialize and heardBy > 0) calls.append((heardBy, FAILURE)) else calls,
  }

  // A missing initial state leaves the timers started before `initialize()`.
  action initMissingBugKeepsTimers = all {
    phase == BUILDING,
    not(initialized),
    phase' = phase,
    table' = table,
    registered' = registered,
    handler' = handler,
    heardBy' = handler,
    failedAtInitialize' = true,
    initialized' = true,
    reason' = FAILURE,
    calls' = calls,
  }

  action step = any {
    init,
    startT,
    startU,
    cancelT,
    register,
    initPresent,
    initMissing,
    start,
    stop,
  }

  // The handler is called at most once per actor.
  val atMostOneCall = calls.length() <= 1
  // A failure recorded at `initialize()` is heard only by a handler held then.
  val failureHeardByEarlyHandler = calls.indices().forall(i =>
    calls[i]._2 == FAILURE implies (calls[i]._1 == heardBy and heardBy > 0))
  // Only a running actor has timers in the scheduler.
  val onlyRunningRegisters = phase != RUNNING implies registered == Set()

  val invariant = atMostOneCall and failureHeardByEarlyHandler and onlyRunningRegisters

  run lateHandlerIsNotCalledTest =
    init
      .then(initMissing)
      .then(register)
      .then(start)
      .then(stop)
      .expect(calls == List())

  run earlyHandlerHearsTheFailureTest =
    init
      .then(register)
      .then(initMissing)
      .then(register)
      .then(start)
      .then(stop)
      .expect(calls == List((1, FAILURE)))

  run timersWithoutInitializeTest =
    init
      .then(startT)
      .then(start)
      .expect(registered == Set("T"))

  run timersAfterAFailedInitializeStandTest =
    init
      .then(startT)
      .then(initMissing)
      .then(startU)
      .then(start)
      .expect(registered == Set("U"))

  run bugLateHandlerTest =
    init
      .then(initMissing)
      .then(register)
      .then(startBugLateHandler)
      .expect(calls == List((1, FAILURE)))

  run bugNeedsInitializeTest =
    init
      .then(startT)
      .then(startBugNeedsInitialize)
      .expect(registered == Set())

  run bugKeepsTimersTest =
    init
      .then(startT)
      .then(initMissingBugKeepsTimers)
      .then(start)
      .expect(registered == Set("T"))
}
