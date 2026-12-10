// SPDX-License-Identifier: Apache-2.0
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Clean-room model of who drives the ordinary end of a system whose actors
// run on a pool (#2317).
//
// A request to end the system (`begin_termination`) only records the end; a
// settle (`settle_after_run`) of some context drives it, one context at a
// time (`SystemLifecycle::begin_terminating`). A pool thread settles after
// each run of an actor (`Executor::run_pooled_ticket`). Thread 1 is the
// caller, threads 2 and 3 the pool's; a pool thread busy driving the end
// takes no other work.
//
// Three hand-offs must not lose the drive:
// - The request wakes the pool: with a pool, `begin_termination` hands it an
//   internal task (`dropWake` leaves it out).
// - A pool thread settles once it has drained the internal tasks, as after a
//   run of an actor, so the end a coordinated shutdown task requested is
//   driven on (`dropDrainSettle` leaves it out). This is the stall of #2317:
//   the last phase of the shutdown requested the end on a pool thread after
//   every actor run had settled, and nothing drove it.
// - A settle another context gives up while the end is driven is owed to the
//   driver, which settles once more when it lets go
//   (`SystemLifecycle::owe_drive` / `finish_drive`; `dropOwed` leaves it out).
//
// Pekko v2.0.0 completes `terminate` on its dispatcher threads without a
// caller driving it (`ActorSystem.scala:1120-1148`, `finalTerminate`
// `:1143-1148`). The invariant states that property: a requested end is
// never left with nobody to drive it.

module termination_drive_handoff {
  var mode: str
  // Whether the end has been requested.
  var endRequested: bool
  // Whether the coordinated shutdown's internal task waits for the pool.
  var shutdownTask: bool
  // Whether an internal task handed to the pool waits to be drained.
  var poolTicket: bool
  // The context that drives the end (0: none).
  var driver: int
  // Whether a drive has entered the stage, and so asked the branch to stop.
  var entered: bool
  // Whether the driver has checked the stage in this drive and found it incomplete.
  var checked: bool
  // Whether another context gave up a settle while the end was driven.
  var owed: bool
  // Whether a pool thread is in the run that stops the branch, and which.
  var runActive: bool
  var runner: int
  var runStarted: bool
  // Whether the branch has stopped.
  var stageComplete: bool
  // Whether each context still has to settle the system.
  var settle1: bool
  var settle2: bool
  var settle3: bool
  // Whether the end has moved past the stage.
  var advanced: bool
  var lastAction: str
  var lastDecision: str

  pure def settleOf(t: int, s1: bool, s2: bool, s3: bool): bool = if (t == 1) s1 else if (t == 2) s2 else s3

  // Whether pool thread `p` is free to take work: it does not drive the end.
  pure def poolFree(p: int, d: int): bool = p != 1 and p != d

  action initWith(m: str): bool = all {
    mode' = m,
    endRequested' = false,
    shutdownTask' = true,
    poolTicket' = false,
    driver' = 0,
    entered' = false,
    checked' = false,
    owed' = false,
    runActive' = false,
    runner' = 0,
    runStarted' = false,
    stageComplete' = false,
    settle1' = false,
    settle2' = false,
    settle3' = false,
    advanced' = false,
    lastAction' = "init",
    lastDecision' = "none",
  }

  action init = initWith("fixed")

  action initDropWake = initWith("dropWake")

  action initDropDrainSettle = initWith("dropDrainSettle")

  action initDropOwed = initWith("dropOwed")

  // The caller requests the end (`terminate` without a coordinated shutdown).
  action callerRequestsEnd = all {
    not(endRequested),
    mode' = mode,
    endRequested' = true,
    shutdownTask' = shutdownTask,
    poolTicket' = (poolTicket or mode != "dropWake"),
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    settle1' = settle1,
    settle2' = settle2,
    settle3' = settle3,
    advanced' = advanced,
    lastAction' = "callerRequestsEnd",
    lastDecision' = lastDecision,
  }

  // The pool thread drains the coordinated shutdown's task, whose last phase
  // requests the end, and settles once the drain returns.
  action shutdownTaskRequestsEnd(p: int): bool = all {
    poolFree(p, driver),
    shutdownTask,
    not(endRequested),
    mode' = mode,
    endRequested' = true,
    shutdownTask' = false,
    poolTicket' = (poolTicket or mode != "dropWake"),
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    settle1' = settle1,
    settle2' = (settle2 or (p == 2 and mode != "dropDrainSettle")),
    settle3' = (settle3 or (p == 3 and mode != "dropDrainSettle")),
    advanced' = advanced,
    lastAction' = "shutdownTaskRequestsEnd",
    lastDecision' = lastDecision,
  }

  // The pool thread drains an internal task handed to it, and settles.
  action drainPoolTicket(p: int): bool = all {
    poolFree(p, driver),
    poolTicket,
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = false,
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    settle1' = settle1,
    settle2' = (settle2 or (p == 2 and mode != "dropDrainSettle")),
    settle3' = (settle3 or (p == 3 and mode != "dropDrainSettle")),
    advanced' = advanced,
    lastAction' = "drainPoolTicket",
    lastDecision' = lastDecision,
  }

  // The pool thread takes the run that stops the branch a drive asked to stop.
  action startRun(p: int): bool = all {
    poolFree(p, driver),
    entered,
    not(runStarted),
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = true,
    runner' = p,
    runStarted' = true,
    stageComplete' = stageComplete,
    settle1' = settle1,
    settle2' = settle2,
    settle3' = settle3,
    advanced' = advanced,
    lastAction' = "startRun",
    lastDecision' = lastDecision,
  }

  // The run returns: the branch has stopped, and the pool thread settles.
  action finishRun = all {
    runActive,
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = false,
    runner' = 0,
    runStarted' = runStarted,
    stageComplete' = true,
    settle1' = settle1,
    settle2' = (settle2 or runner == 2),
    settle3' = (settle3 or runner == 3),
    advanced' = advanced,
    lastAction' = "finishRun",
    lastDecision' = lastDecision,
  }

  // Context `t` settles (`TerminationSettleDecision::decide`): nothing to
  // drive before the request; an active run leaves the end to that run's own
  // settle; a drive held by another context turns the settle away (and owes
  // it to the driver); otherwise `t` takes the drive.
  action settle(t: int): bool = all {
    settleOf(t, settle1, settle2, settle3),
    not(advanced),
    val decision =
      if (not(endRequested) or runActive) "Idle"
      else if (driver != 0) "TurnedAway"
      else "Drive"
    all {
      mode' = mode,
      endRequested' = endRequested,
      shutdownTask' = shutdownTask,
      poolTicket' = poolTicket,
      driver' = if (decision == "Drive") t else driver,
      entered' = (entered or decision == "Drive"),
      checked' = if (decision == "Drive") false else checked,
      owed' =
        if (decision == "Drive") false
        else if (decision == "TurnedAway" and mode != "dropOwed" and driver != t) true
        else owed,
      runActive' = runActive,
      runner' = runner,
      runStarted' = runStarted,
      stageComplete' = stageComplete,
      settle1' = if (t == 1) false else settle1,
      settle2' = if (t == 2) false else settle2,
      settle3' = if (t == 3) false else settle3,
      advanced' = advanced,
      lastAction' = "settle",
      lastDecision' = decision,
    },
  }

  // The driver checks the stage: a complete stage moves the end on and ends
  // the drive; an incomplete one is recorded for the drive to let go.
  action check(t: int): bool = all {
    driver == t,
    not(checked),
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = if (stageComplete) 0 else driver,
    entered' = entered,
    checked' = not(stageComplete),
    owed' = if (stageComplete) false else owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    settle1' = settle1,
    settle2' = settle2,
    settle3' = settle3,
    advanced' = stageComplete,
    lastAction' = "check",
    lastDecision' = if (stageComplete) "Advanced" else "Incomplete",
  }

  // The driver lets go of the drive. A settle owed to it makes it settle
  // once more.
  action letGo(t: int): bool = all {
    driver == t,
    checked,
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = 0,
    entered' = entered,
    checked' = false,
    owed' = false,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    settle1' = if (t == 1 and owed) true else settle1,
    settle2' = if (t == 2 and owed) true else settle2,
    settle3' = if (t == 3 and owed) true else settle3,
    advanced' = advanced,
    lastAction' = "letGo",
    lastDecision' = if (owed) "Redrive" else "Released",
  }

  // The caller calls into the system once more, which settles it.
  action callerCalls = all {
    not(settle1),
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    settle1' = true,
    settle2' = settle2,
    settle3' = settle3,
    advanced' = advanced,
    lastAction' = "callerCalls",
    lastDecision' = lastDecision,
  }

  action stutter = all {
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    settle1' = settle1,
    settle2' = settle2,
    settle3' = settle3,
    advanced' = advanced,
    lastAction' = "stutter",
    lastDecision' = lastDecision,
  }

  action step = {
    nondet t = Set(1, 2, 3).oneOf()
    any {
      callerRequestsEnd,
      shutdownTaskRequestsEnd(t),
      drainPoolTicket(t),
      startRun(t),
      finishRun,
      settle(t),
      check(t),
      letGo(t),
      callerCalls,
      stutter,
    }
  }

  // A requested end is never left with nobody to drive it: some context
  // drives it or still has to settle, or the pool has a run (queued once a
  // drive asked the branch to stop, or running) or a task to drain.
  val noStrandedEnd =
    (endRequested and not(advanced))
      implies (driver != 0 or settle1 or settle2 or settle3 or runActive or (entered and not(runStarted)) or poolTicket)

  // An owed settle exists only while the end is driven.
  val owedOnlyWhileDriven = owed implies driver != 0

  val invariant = noStrandedEnd and owedOnlyWhileDriven

  // #2317 with the fix: the shutdown task requests the end on a pool
  // thread, which settles once the drain returns and drives the end on.
  run fixedShutdownTaskDrivesTheEndTest =
    init
      .then(shutdownTaskRequestsEnd(2)).expect(endRequested and settle2 and invariant)
      .then(settle(2)).expect(driver == 2 and lastDecision == "Drive")
      .then(startRun(3))
      .then(check(2)).expect(checked and invariant)
      .then(letGo(2)).expect(driver == 0 and invariant)
      .then(finishRun).expect(settle3)
      .then(settle(3)).expect(driver == 3)
      .then(check(3)).expect(advanced and invariant)

  // `terminate` without a shutdown: the request hands the pool a task, whose
  // drain settles and drives the end.
  run fixedCallerRequestWakesThePoolTest =
    init
      .then(callerRequestsEnd).expect(poolTicket and invariant)
      .then(drainPoolTicket(2)).expect(settle2 and not(poolTicket))
      .then(settle(2)).expect(driver == 2 and lastDecision == "Drive" and invariant)

  // Settles turned away while the end is driven are owed to the driver.
  run fixedRedrivesAfterTurnedAwaySettleTest =
    init
      .then(callerRequestsEnd)
      .then(callerCalls)
      .then(settle(1)).expect(driver == 1 and lastDecision == "Drive")
      .then(startRun(2))
      .then(check(1)).expect(checked and lastDecision == "Incomplete")
      .then(finishRun)
      .then(drainPoolTicket(3))
      .then(settle(2)).expect(lastDecision == "TurnedAway" and owed and invariant)
      .then(settle(3)).expect(lastDecision == "TurnedAway" and owed and invariant)
      .then(letGo(1)).expect(driver == 0 and settle1 and lastDecision == "Redrive" and invariant)
      .then(settle(1)).expect(driver == 1)
      .then(check(1)).expect(advanced and invariant)

  // Negative control (#2317): without the settle after a drain, the end the
  // shutdown task requested is stranded.
  run dropDrainSettleStrandsTheEndTest =
    initDropDrainSettle
      .then(shutdownTaskRequestsEnd(2)).expect(endRequested and not(settle2) and poolTicket)
      .then(drainPoolTicket(3)).expect(not(poolTicket) and not(settle3) and not(invariant))

  // Negative control: without the wake, the end the caller requested is
  // stranded.
  run dropWakeStrandsTheEndTest =
    initDropWake
      .then(callerRequestsEnd).expect(endRequested and not(poolTicket) and not(invariant))

  // Negative control: without the owed settle, the turned-away settles are
  // lost.
  run dropOwedStrandsTheEndTest =
    initDropOwed
      .then(callerRequestsEnd)
      .then(callerCalls)
      .then(settle(1))
      .then(startRun(2))
      .then(check(1))
      .then(finishRun)
      .then(drainPoolTicket(3))
      .then(settle(2)).expect(lastDecision == "TurnedAway" and not(owed))
      .then(settle(3)).expect(lastDecision == "TurnedAway" and not(owed))
      .then(letGo(1)).expect(lastDecision == "Released" and not(advanced) and not(invariant))
}
