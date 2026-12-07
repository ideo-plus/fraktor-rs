// FSM construction (crates/fraktor-actor-kernel/src/kernel/actor/fsm_construction.rs).
//
// The model of what Pekko v2.0.0's FSM subclass does in its constructor
// that #1209 and #1426 port (FSM.scala 553, 593, 611, 679-680, 690-701,
// 886-888, 933-946). The constructor may start and cancel named timers,
// register the termination handler, start a timer the scheduler rejects,
// and call `initialize()`, in the constructor or in `preStart`.
//
// `initialize()` decides at the call: when the initial state has no state
// function, `terminate` records a failure, ends the timers started so far,
// and calls the handler registered so far; a handler registered later is
// never called, and the recorded reason makes the `postStop` that follows
// do nothing, so the timers started after it stay scheduled. A start the
// scheduler rejects throws at its call: the timers started before it stay
// scheduled, the constructor fails, and nothing after the call happens.
// Timers started in the constructor reach the scheduler whether or not
// `initialize()` is called. `initialize()` in `preStart` runs after the
// constructor's timers reached the scheduler; the port reports it at the
// next message or the stop.
//
// The building phase has no actor. `start` creates it (the constructor
// runs, then `preStart`); `message` sends it an ordinary message; `stop`
// stops it. The compared state is the phase, the handler calls as
// (handler version, reason), and the timers the actor has registered with
// the scheduler.
//
// Reasons: 0 none, 2 Shutdown, 3 Failure.
module fsm_construction {
  // 0 building, 1 running, 2 stopped, 3 failed to start.
  var phase: int
  // The timers the constructor has in its table.
  var table: Set[str]
  // The timers the actor has registered with the scheduler.
  var registered: Set[str]
  // The version of the handler `onTermination` holds now (0: none).
  var handler: int
  // The handler `initialize()` found for a missing state (0: none), and
  // whether its call is still to be made when the actor starts.
  var heardBy: int
  var failedAtInitialize: bool
  var initialized: bool
  var reason: int
  // A rejected start: whether the constructor made one, and the timers it
  // had started before it.
  var hasLong: bool
  var keptAtLong: Set[str]
  // `initialize()` in `preStart` on a missing state, waiting for its report.
  var initInPreStart: bool
  var lateFailurePending: bool
  // Each handler call, as (handler version, reason).
  var calls: List[(int, int)]

  pure val BUILDING = 0
  pure val RUNNING = 1
  pure val STOPPED = 2
  pure val FAILED = 3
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
    hasLong' = false,
    keptAtLong' = Set(),
    initInPreStart' = false,
    lateFailurePending' = false,
    calls' = List(),
  }

  action building(t: Set[str], h: int): bool = all {
    phase == BUILDING,
    not(hasLong),
    phase' = phase,
    table' = t,
    registered' = registered,
    handler' = h,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
  }

  action startTimer(name: str): bool = building(table.union(Set(name)), handler)
  action startT = startTimer("T")
  action startU = startTimer("U")
  action cancelT = building(table.exclude(Set("T")), handler)
  action register = all { handler < MAX_HANDLER, building(table, handler + 1) }

  // A start the scheduler rejects: the constructor fails at this call.
  action startLong = all {
    phase == BUILDING,
    not(hasLong),
    phase' = phase,
    table' = table,
    registered' = registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    hasLong' = true,
    keptAtLong' = table,
    initInPreStart' = initInPreStart,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
  }

  // `initialize()` in the constructor with the initial state present: the
  // transition runs when the actor starts.
  action initPresent = all {
    not(initialized),
    not(initInPreStart),
    phase == BUILDING,
    not(hasLong),
    phase' = phase,
    table' = table,
    registered' = registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = false,
    initialized' = true,
    reason' = reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
  }

  // `initialize()` in the constructor with the initial state missing:
  // `terminate` at the call.
  action initMissing = all {
    not(initialized),
    not(initInPreStart),
    phase == BUILDING,
    not(hasLong),
    phase' = phase,
    table' = Set(),
    registered' = registered,
    handler' = handler,
    heardBy' = handler,
    failedAtInitialize' = true,
    initialized' = true,
    reason' = FAILURE,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
  }

  // The constructor leaves `initialize()` with the state missing to
  // `preStart`.
  action initMissingInPreStart = all {
    not(initialized),
    not(initInPreStart),
    phase == BUILDING,
    not(hasLong),
    phase' = phase,
    table' = table,
    registered' = registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = true,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
  }

  // The actor starts: the timers of the table reach the scheduler, and the
  // handler `initialize()` found is called for a missing state. A rejected
  // start fails it with the timers started before that call registered,
  // after the handler of an `initialize()` that came before it.
  action start = all {
    phase == BUILDING,
    phase' = if (hasLong) FAILED else RUNNING,
    table' = table,
    registered' = if (hasLong) keptAtLong else table,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = (initialized or initInPreStart),
    reason' = if (initInPreStart and not(hasLong)) FAILURE else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = (initInPreStart and not(hasLong)),
    calls' = if (failedAtInitialize and heardBy > 0) calls.append((heardBy, FAILURE)) else calls,
  }

  // The report of `initialize()` in `preStart`: the timers it ended leave
  // the scheduler and the handler hears the failure.
  def lateReport(cs: List[(int, int)]): List[(int, int)] =
    if (lateFailurePending and handler > 0) cs.append((handler, FAILURE)) else cs

  // A subscription reaches the running actor (an ordinary message in a
  // missing state would fail it, as Pekko's `processEvent` does).
  action message = all {
    phase == RUNNING,
    phase' = phase,
    table' = table,
    registered' = if (lateFailurePending) Set() else registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = false,
    calls' = lateReport(calls),
  }

  // A stop from outside: `postStop` runs `terminate` with `Shutdown`, which
  // ends the timers and calls the handler, and does nothing when a reason is
  // recorded, so the timers started after a failed `initialize()` stay.
  action stop = all {
    phase == RUNNING,
    phase' = STOPPED,
    table' = Set(),
    registered' = if (lateFailurePending or reason == NONE) Set() else registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = if (reason == NONE) SHUTDOWN else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = false,
    calls' = if (lateFailurePending) lateReport(calls)
      else if (reason == NONE and handler > 0) calls.append((handler, SHUTDOWN))
      else calls,
  }

  // Defects the replay must reject (the behaviour before #1209, #1426, and
  // the review of #1914).

  // The handler that hears a missing initial state is the one held when the
  // actor starts, not the one held at `initialize()`.
  action startBugLateHandler = all {
    phase == BUILDING,
    phase' = if (hasLong) FAILED else RUNNING,
    table' = table,
    registered' = if (hasLong) keptAtLong else table,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = (initialized or initInPreStart),
    reason' = if (initInPreStart and not(hasLong)) FAILURE else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = (initInPreStart and not(hasLong)),
    calls' = if (failedAtInitialize and handler > 0) calls.append((handler, FAILURE)) else calls,
  }

  // A machine whose constructor did not call `initialize()` never reflects
  // its timers into the scheduler.
  action startBugNeedsInitialize = all {
    phase == BUILDING,
    phase' = if (hasLong) FAILED else RUNNING,
    table' = table,
    registered' = if (hasLong) keptAtLong else if (initialized) table else Set(),
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = (initialized or initInPreStart),
    reason' = if (initInPreStart and not(hasLong)) FAILURE else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = (initInPreStart and not(hasLong)),
    calls' = if (failedAtInitialize and heardBy > 0) calls.append((heardBy, FAILURE)) else calls,
  }

  // A missing initial state leaves the timers started before `initialize()`.
  action initMissingBugKeepsTimers = all {
    not(initialized),
    not(initInPreStart),
    phase == BUILDING,
    not(hasLong),
    phase' = phase,
    table' = table,
    registered' = registered,
    handler' = handler,
    heardBy' = handler,
    failedAtInitialize' = true,
    initialized' = true,
    reason' = FAILURE,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
  }

  // A rejected start drops the timers started before it.
  action startBugLongDropsEarlier = all {
    phase == BUILDING,
    phase' = if (hasLong) FAILED else RUNNING,
    table' = table,
    registered' = if (hasLong) Set() else table,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = (initialized or initInPreStart),
    reason' = if (initInPreStart and not(hasLong)) FAILURE else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = (initInPreStart and not(hasLong)),
    calls' = if (failedAtInitialize and heardBy > 0) calls.append((heardBy, FAILURE)) else calls,
  }

  // The stop after a failed `initialize()` ends the timers started after it.
  action stopBugEndsLaterTimers = all {
    phase == RUNNING,
    phase' = STOPPED,
    table' = Set(),
    registered' = Set(),
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = if (reason == NONE) SHUTDOWN else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = false,
    calls' = if (lateFailurePending) lateReport(calls)
      else if (reason == NONE and handler > 0) calls.append((handler, SHUTDOWN))
      else calls,
  }

  // `initialize()` in `preStart` ends the timers but never calls the handler.
  action messageBugLateInitializeUnreported = all {
    phase == RUNNING,
    phase' = phase,
    table' = table,
    registered' = if (lateFailurePending) Set() else registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = false,
    calls' = calls,
  }

  action step = any {
    init,
    startT,
    startU,
    cancelT,
    register,
    startLong,
    initPresent,
    initMissing,
    initMissingInPreStart,
    start,
    message,
    stop,
  }

  // The handler is called at most once per actor.
  val atMostOneCall = calls.length() <= 1
  // A failure recorded at `initialize()` in the constructor is heard only by
  // the handler held then.
  val failureHeardByEarlyHandler = calls.indices().forall(i =>
    (calls[i]._2 == FAILURE and failedAtInitialize) implies (calls[i]._1 == heardBy and heardBy > 0))
  // Nothing reaches the scheduler while the actor is built.
  val buildingRegistersNothing = phase == BUILDING implies registered == Set()
  // A stop with no recorded reason ends every timer.
  val stopWithoutFailureEndsTimers = (phase == STOPPED and not(failedAtInitialize)) implies registered == Set()
  // A failed start registered only timers the constructor started before
  // the rejected start.
  val failedStartKeepsEarlierTimers = phase == FAILED implies registered == keptAtLong

  val invariant = atMostOneCall
    and failureHeardByEarlyHandler
    and buildingRegistersNothing
    and stopWithoutFailureEndsTimers
    and failedStartKeepsEarlierTimers

  run lateHandlerIsNotCalledTest =
    init.then(initMissing).then(register).then(start).then(stop)
      .expect(calls == List())

  run earlyHandlerHearsTheFailureTest =
    init.then(register).then(initMissing).then(register).then(start).then(stop)
      .expect(calls == List((1, FAILURE)))

  run timersWithoutInitializeTest =
    init.then(startT).then(start)
      .expect(registered == Set("T"))

  run timersAfterAFailedInitializeStandTest =
    init.then(startT).then(initMissing).then(startU).then(start)
      .expect(registered == Set("U"))

  run stopAfterAFailedInitializeKeepsLaterTimersTest =
    init.then(initMissing).then(startU).then(start).then(stop)
      .expect(phase == STOPPED and registered == Set("U"))

  run longStartKeepsEarlierTimersTest =
    init.then(startT).then(startLong).then(start)
      .expect(phase == FAILED and registered == Set("T") and calls == List())

  run failedInitializeBeforeLongStartIsHeardTest =
    init.then(register).then(initMissing).then(startU).then(startLong).then(start)
      .expect(phase == FAILED and registered == Set("U") and calls == List((1, FAILURE)))

  run initializeInPreStartIsReportedTest =
    init.then(register).then(startT).then(initMissingInPreStart).then(start)
      .expect(registered == Set("T") and calls == List())
      .then(message)
      .expect(registered == Set() and calls == List((1, FAILURE)))

  run bugLateHandlerTest =
    init.then(initMissing).then(register).then(startBugLateHandler)
      .expect(calls == List((1, FAILURE)))

  run bugNeedsInitializeTest =
    init.then(startT).then(startBugNeedsInitialize)
      .expect(registered == Set())

  run bugKeepsTimersTest =
    init.then(startT).then(initMissingBugKeepsTimers).then(start)
      .expect(registered == Set("T"))

  run bugLongDropsEarlierTest =
    init.then(startT).then(startLong).then(startBugLongDropsEarlier)
      .expect(registered == Set())

  run bugStopEndsLaterTimersTest =
    init.then(initMissing).then(startU).then(start).then(stopBugEndsLaterTimers)
      .expect(registered == Set())

  run bugLateInitializeUnreportedTest =
    init.then(register).then(initMissingInPreStart).then(start).then(messageBugLateInitializeUnreported)
      .expect(calls == List())
}
