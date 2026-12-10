// SPDX-License-Identifier: Apache-2.0
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Models the race between `ActorSystem::terminate_and_run` (`drain_end_until_idle`)
// and pool workers executing popped `InternalTaskExecutor` tasks
// (`CoordinatedShutdown::drive`) or deferred termination completion
// (`register_on_termination` callbacks + `FinishOnDrop`) outside the system
// permit (#2242).
//
// In fixed mode (`init`), `decidePoolDrain` matches
// `fraktor_actor_kernel_domain::executor::PoolDrainDecision::decide`:
// draining returns `Idle` only when the internal queue is empty, no other
// worker is executing a popped internal task or deferred completion, AND no
// worker completed since the caller's last executor drive (`completedEpoch == observedEpoch`).
//
// Broken modes (`initIgnoreInFlight`, `initIgnoreDeferred`, `initIgnoreEpoch`)
// model the pre-fix bugs and the `callerRunEnd -> workerFinishInternal -> callerCheckDrain`
// race where `terminate_and_run` returned early with `terminationCompleted == false`.

module pool_drain_idle {
  var mode: str
  var queueLen: int
  var inFlight: int
  var deferred: int
  var completedEpoch: int
  var observedEpoch: int
  var hasDriven: bool
  var terminateRequested: bool
  var terminateStarted: bool
  var terminationCompleted: bool
  var callerReturned: bool
  var lastAction: str
  var lastDecision: str

  pure def decidePoolDrain(
    m: str,
    queueEmpty: bool,
    inFlightWorkers: int,
    deferredCompletions: int,
    workerCompletedSinceDrive: bool
  ): str =
    if (not(queueEmpty)) "DrainQueued"
    else if (m == "fixed" and (inFlightWorkers > 0 or deferredCompletions > 0)) "WaitForWorkers"
    else if (m == "ignoreInFlight" and deferredCompletions > 0) "WaitForWorkers"
    else if (m == "ignoreDeferred" and inFlightWorkers > 0) "WaitForWorkers"
    else if (m == "ignoreEpoch" and (inFlightWorkers > 0 or deferredCompletions > 0)) "WaitForWorkers"
    else if (m != "ignoreEpoch" and workerCompletedSinceDrive) "Redrive"
    else "Idle"

  action initWith(m: str): bool = all {
    mode' = m,
    queueLen' = 0,
    inFlight' = 0,
    deferred' = 0,
    completedEpoch' = 0,
    observedEpoch' = 0,
    hasDriven' = false,
    terminateRequested' = false,
    terminateStarted' = false,
    terminationCompleted' = false,
    callerReturned' = false,
    lastAction' = "init",
    lastDecision' = "none",
  }

  action init = initWith("fixed")

  action initIgnoreInFlight = initWith("ignoreInFlight")

  action initIgnoreDeferred = initWith("ignoreDeferred")

  action initIgnoreEpoch = initWith("ignoreEpoch")

  action startTerminate = all {
    not(callerReturned),
    not(terminateRequested),
    mode' = mode,
    queueLen' = queueLen + 1,
    inFlight' = inFlight,
    deferred' = deferred,
    completedEpoch' = completedEpoch,
    observedEpoch' = observedEpoch,
    hasDriven' = hasDriven,
    terminateRequested' = true,
    terminateStarted' = terminateStarted,
    terminationCompleted' = terminationCompleted,
    callerReturned' = callerReturned,
    lastAction' = "startTerminate",
    lastDecision' = lastDecision,
  }

  action workerPopInternal = all {
    queueLen > 0,
    mode' = mode,
    queueLen' = queueLen - 1,
    inFlight' = inFlight + 1,
    deferred' = deferred,
    completedEpoch' = completedEpoch,
    observedEpoch' = observedEpoch,
    hasDriven' = hasDriven,
    terminateRequested' = terminateRequested,
    terminateStarted' = terminateStarted,
    terminationCompleted' = terminationCompleted,
    callerReturned' = callerReturned,
    lastAction' = "workerPopInternal",
    lastDecision' = lastDecision,
  }

  action workerFinishInternal = all {
    inFlight > 0,
    mode' = mode,
    queueLen' = queueLen,
    inFlight' = inFlight - 1,
    deferred' = deferred,
    completedEpoch' = completedEpoch + 1,
    observedEpoch' = observedEpoch,
    hasDriven' = hasDriven,
    terminateRequested' = terminateRequested,
    terminateStarted' = true,
    terminationCompleted' = terminationCompleted,
    callerReturned' = callerReturned,
    lastAction' = "workerFinishInternal",
    lastDecision' = lastDecision,
  }

  action callerDrainQueued = all {
    not(callerReturned),
    queueLen > 0,
    mode' = mode,
    queueLen' = queueLen - 1,
    inFlight' = inFlight,
    deferred' = deferred,
    completedEpoch' = completedEpoch,
    observedEpoch' = observedEpoch,
    hasDriven' = false,
    terminateRequested' = terminateRequested,
    terminateStarted' = true,
    terminationCompleted' = terminationCompleted,
    callerReturned' = callerReturned,
    lastAction' = "callerDrainQueued",
    lastDecision' = "DrainQueued",
  }

  action workerFinishTerminationDeferred = all {
    terminateStarted,
    not(terminationCompleted),
    deferred == 0,
    mode' = mode,
    queueLen' = queueLen,
    inFlight' = inFlight,
    deferred' = 1,
    completedEpoch' = completedEpoch,
    observedEpoch' = observedEpoch,
    hasDriven' = hasDriven,
    terminateRequested' = terminateRequested,
    terminateStarted' = terminateStarted,
    terminationCompleted' = terminationCompleted,
    callerReturned' = callerReturned,
    lastAction' = "workerFinishTerminationDeferred",
    lastDecision' = lastDecision,
  }

  action workerCompleteDeferred = all {
    deferred > 0,
    mode' = mode,
    queueLen' = queueLen,
    inFlight' = inFlight,
    deferred' = deferred - 1,
    completedEpoch' = completedEpoch + 1,
    observedEpoch' = observedEpoch,
    hasDriven' = hasDriven,
    terminateRequested' = terminateRequested,
    terminateStarted' = terminateStarted,
    terminationCompleted' = true,
    callerReturned' = callerReturned,
    lastAction' = "workerCompleteDeferred",
    lastDecision' = lastDecision,
  }

  // Mirrors `drain_executor_with_wait`: snapshots `observedEpoch = completedEpoch`
  // right before `Executor::lend(run_end_until_idle)`.
  action callerRunEnd = all {
    not(callerReturned),
    terminateRequested,
    mode' = mode,
    queueLen' = queueLen,
    inFlight' = inFlight,
    deferred' = deferred,
    completedEpoch' = completedEpoch,
    observedEpoch' = completedEpoch,
    hasDriven' = true,
    terminateRequested' = terminateRequested,
    terminateStarted' = terminateStarted,
    terminationCompleted' = if (terminateStarted and deferred == 0) true else terminationCompleted,
    callerReturned' = callerReturned,
    lastAction' = "callerRunEnd",
    lastDecision' = lastDecision,
  }

  // Runs strictly after `callerRunEnd` (`hasDriven`), with NO artificial guard
  // excluding `callerRunEnd -> workerFinishInternal -> callerCheckDrain`.
  action callerCheckDrain = all {
    not(callerReturned),
    terminateRequested,
    hasDriven,
    val stale = completedEpoch != observedEpoch
    val decision = decidePoolDrain(mode, queueLen == 0, inFlight, deferred, stale)
    all {
      mode' = mode,
      queueLen' = queueLen,
      inFlight' = inFlight,
      deferred' = deferred,
      completedEpoch' = completedEpoch,
      observedEpoch' = observedEpoch,
      hasDriven' = false,
      terminateRequested' = terminateRequested,
      terminateStarted' = terminateStarted,
      terminationCompleted' = terminationCompleted,
      callerReturned' = (decision == "Idle"),
      lastAction' = "callerCheckDrain",
      lastDecision' = decision,
    }
  }

  action stutter = all {
    mode' = mode,
    queueLen' = queueLen,
    inFlight' = inFlight,
    deferred' = deferred,
    completedEpoch' = completedEpoch,
    observedEpoch' = observedEpoch,
    hasDriven' = hasDriven,
    terminateRequested' = terminateRequested,
    terminateStarted' = terminateStarted,
    terminationCompleted' = terminationCompleted,
    callerReturned' = callerReturned,
    lastAction' = "stutter",
    lastDecision' = lastDecision,
  }

  action step = any {
    startTerminate,
    workerPopInternal,
    workerFinishInternal,
    callerDrainQueued,
    workerFinishTerminationDeferred,
    workerCompleteDeferred,
    callerRunEnd,
    callerCheckDrain,
    stutter,
  }

  val invariant = all {
    queueLen >= 0,
    inFlight >= 0,
    deferred >= 0,
    callerReturned implies terminationCompleted,
    callerReturned implies (queueLen == 0 and inFlight == 0 and deferred == 0),
  }

  run fixedWaitsForInFlightWorkerTest =
    init
      .then(startTerminate)
      .then(workerPopInternal)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(not(callerReturned) and lastDecision == "WaitForWorkers" and invariant)
      .then(workerFinishInternal)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(callerReturned and terminationCompleted and lastDecision == "Idle" and invariant)

  run fixedRedrivesWhenWorkerFinishesBetweenRunEndAndCheckTest =
    init
      .then(startTerminate)
      .then(workerPopInternal)
      .then(callerRunEnd)
      .then(workerFinishInternal)
      .then(callerCheckDrain)
      .expect(not(callerReturned) and lastDecision == "Redrive" and invariant)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(callerReturned and terminationCompleted and lastDecision == "Idle" and invariant)

  run fixedWaitsForDeferredCompletionTest =
    init
      .then(startTerminate)
      .then(callerDrainQueued)
      .then(workerFinishTerminationDeferred)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(not(callerReturned) and lastDecision == "WaitForWorkers" and invariant)
      .then(workerCompleteDeferred)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(callerReturned and terminationCompleted and lastDecision == "Idle" and invariant)

  run brokenIgnoreInFlightViolatesInvariantTest =
    initIgnoreInFlight
      .then(startTerminate)
      .then(workerPopInternal)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(callerReturned and not(terminationCompleted) and not(invariant))

  run brokenIgnoreDeferredViolatesInvariantTest =
    initIgnoreDeferred
      .then(startTerminate)
      .then(callerDrainQueued)
      .then(workerFinishTerminationDeferred)
      .then(callerRunEnd)
      .then(callerCheckDrain)
      .expect(callerReturned and not(terminationCompleted) and not(invariant))

  run brokenIgnoreEpochViolatesInvariantTest =
    initIgnoreEpoch
      .then(startTerminate)
      .then(workerPopInternal)
      .then(callerRunEnd)
      .then(workerFinishInternal)
      .then(callerCheckDrain)
      .expect(callerReturned and not(terminationCompleted) and not(invariant))
}
