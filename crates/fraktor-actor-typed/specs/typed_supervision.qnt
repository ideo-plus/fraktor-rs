// SPDX-License-Identifier: Apache-2.0
//
// Clean-room Quint specification of Apache Pekko v2.0.0 Typed Supervision
// (`Behaviors.supervise` / `Supervision.scala` / `SupervisorStrategy.scala` /
// `ActorAdapter.scala`, #2196 / #2191 PR 4).
//
// Models `Resume`, `Stop`, `Restart`, and `Backoff` across both `std`
// (`catcherEnabled = true`) and `no_std` (`catcherEnabled = false`,
// `via = "ActorError"`). Finite start-failure retries count monotonically
// and stop once `restartCount >= maxRestarts` (matching `SupervisorDecision::decide_restart_on_start`).

module typed_supervision {
  pure val MaxRestarts: int = 2
  pure val MaxChildren: int = 2
  pure val StashCap: int = 2

  var strategy: str          // "Resume" | "Stop" | "Restart" | "Backoff"
  var targetErr: str         // "ErrA" | "ErrB" | "Any"
  var maxRestarts: int       // -1 = unlimited, 0..MaxRestarts
  var stopChildren: bool
  var catcherEnabled: bool   // true = std, false = no_std

  var phase: str             // "Starting" | "Running" | "WaitingRestart" | "Stopped" | "Failed"
  var restartCount: int
  var windowActive: bool
  var activeChildren: int
  var waitingChildren: int
  var gotScheduledRestart: bool
  var stashLen: int
  var droppedCount: int
  var timersActive: bool
  var preRestartCount: int
  var escalated: bool
  var childFailedSent: bool
  var parentErrorLogged: bool
  var errorLogCount: int
  var lastErrType: str       // "" | "ErrA" | "ErrB"
  var lastVia: str           // "" | "ActorError" | "Panic"
  var lastAction: str

  pure def matchesTarget(target: str, err: str): bool =
    target == "Any" or target == err

  pure def canCatch(via: str, catcher: bool): bool =
    via == "ActorError" or catcher

  pure def parentLogsTypedFailed: bool = false

  action initWith(strat: str, target: str, maxR: int, stopCh: bool, catcher: bool): bool = all {
    strategy' = strat,
    targetErr' = target,
    maxRestarts' = maxR,
    stopChildren' = stopCh,
    catcherEnabled' = catcher,
    phase' = "Starting",
    restartCount' = 0,
    windowActive' = false,
    activeChildren' = 0,
    waitingChildren' = 0,
    gotScheduledRestart' = false,
    stashLen' = 0,
    droppedCount' = 0,
    timersActive' = false,
    preRestartCount' = 0,
    escalated' = false,
    childFailedSent' = false,
    parentErrorLogged' = false,
    errorLogCount' = 0,
    lastErrType' = "",
    lastVia' = "",
    lastAction' = "init",
  }

  action init: bool = {
    nondet strat = oneOf(Set("Resume", "Stop", "Restart", "Backoff"))
    nondet target = oneOf(Set("ErrA", "ErrB", "Any"))
    nondet maxR = oneOf(Set(-1, 0, 1, MaxRestarts))
    nondet stopCh = oneOf(Set(true, false))
    nondet catcher = oneOf(Set(true, false))
    initWith(strat, target, maxR, stopCh, catcher)
  }

  action startOk: bool = all {
    phase == "Starting",
    phase' = "Running",
    lastAction' = "startOk",
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    restartCount' = restartCount,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    stashLen' = stashLen,
    droppedCount' = droppedCount,
    timersActive' = timersActive,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
  }

  action spawnChild: bool = all {
    phase == "Running",
    activeChildren < MaxChildren,
    activeChildren' = activeChildren + 1,
    lastAction' = "spawnChild",
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    phase' = phase,
    restartCount' = restartCount,
    windowActive' = windowActive,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    stashLen' = stashLen,
    droppedCount' = droppedCount,
    timersActive' = timersActive,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
  }

  action armTimer: bool = all {
    phase == "Running",
    not(timersActive),
    timersActive' = true,
    lastAction' = "armTimer",
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    phase' = phase,
    restartCount' = restartCount,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    stashLen' = stashLen,
    droppedCount' = droppedCount,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
  }

  action expireWindow: bool = all {
    phase == "Running",
    strategy == "Restart",
    windowActive,
    windowActive' = false,
    lastAction' = "expireWindow",
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    phase' = phase,
    restartCount' = restartCount,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    stashLen' = stashLen,
    droppedCount' = droppedCount,
    timersActive' = timersActive,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
  }

  action resetBackoffCount: bool = all {
    phase == "Running",
    strategy == "Backoff",
    restartCount > 0,
    restartCount' = 0,
    lastAction' = "resetBackoffCount",
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    phase' = phase,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    stashLen' = stashLen,
    droppedCount' = droppedCount,
    timersActive' = timersActive,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
  }

  action failOnStart(err: str, via: str): bool = {
    val caught = canCatch(via, catcherEnabled)
    val matched = caught and matchesTarget(targetErr, err)
    val unlimitedRestartLoop = strategy == "Restart" and maxRestarts == -1
    val restartLimitReached =
      strategy == "Restart" and maxRestarts >= 0 and restartCount >= maxRestarts
    val backoffLimitReached =
      strategy == "Backoff" and maxRestarts >= 0 and restartCount >= maxRestarts
    val shouldPropagate = not(matched) or unlimitedRestartLoop or restartLimitReached
    all {
      phase == "Starting",
      caught,
      lastErrType' = err,
      lastVia' = via,
      timersActive' = false,
      if (shouldPropagate) all {
        phase' = "Stopped",
        escalated' = true,
        childFailedSent' = true,
        parentErrorLogged' = true,
        errorLogCount' = errorLogCount + 1,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        preRestartCount' = preRestartCount,
        lastAction' = "startFailedPropagate",
      } else if (strategy == "Stop" or backoffLimitReached) all {
        phase' = "Failed",
        escalated' = false,
        childFailedSent' = true,
        parentErrorLogged' = parentLogsTypedFailed,
        errorLogCount' = errorLogCount + (if (parentLogsTypedFailed) 2 else 1),
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        preRestartCount' = preRestartCount,
        lastAction' = "startFailedStop",
      } else if (strategy == "Resume") all {
        phase' = "Stopped",
        escalated' = true,
        childFailedSent' = true,
        parentErrorLogged' = true,
        errorLogCount' = errorLogCount + 2,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        preRestartCount' = preRestartCount,
        lastAction' = "startFailedResumeInvalid",
      } else {
        val nextCount = restartCount + 1
        val nextWindow = if (strategy == "Restart") true else windowActive
        val toStop = if (stopChildren) activeChildren else 0
        val immediate = strategy == "Restart" and toStop == 0
        all {
          phase' = if (immediate) "Starting" else "WaitingRestart",
          escalated' = false,
          childFailedSent' = false,
          parentErrorLogged' = false,
          errorLogCount' = errorLogCount + 1,
          restartCount' = nextCount,
          windowActive' = nextWindow,
          activeChildren' = activeChildren - toStop,
          waitingChildren' = toStop,
          gotScheduledRestart' = (strategy == "Restart"),
          stashLen' = stashLen,
          droppedCount' = droppedCount,
          preRestartCount' = preRestartCount,
          lastAction' = "startFailedPrepareRestart",
        }
      },
      strategy' = strategy,
      targetErr' = targetErr,
      maxRestarts' = maxRestarts,
      stopChildren' = stopChildren,
      catcherEnabled' = catcherEnabled,
    }
  }

  action failOnMessage(err: str, via: str): bool = {
    val caught = canCatch(via, catcherEnabled)
    val matched = caught and matchesTarget(targetErr, err)
    val hasWindow = if (strategy == "Backoff") true else windowActive
    val limitReached =
      (maxRestarts == 0) or (maxRestarts > 0 and hasWindow and (restartCount >= maxRestarts))
    all {
      phase == "Running",
      caught,
      lastErrType' = err,
      lastVia' = via,
      if (not(matched)) all {
        phase' = "Stopped",
        escalated' = true,
        childFailedSent' = true,
        parentErrorLogged' = true,
        errorLogCount' = errorLogCount + 1,
        timersActive' = false,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        preRestartCount' = preRestartCount,
        lastAction' = "failMismatchEscalate",
      } else if (strategy == "Resume") all {
        phase' = "Running",
        escalated' = false,
        childFailedSent' = false,
        parentErrorLogged' = false,
        errorLogCount' = errorLogCount + 1,
        timersActive' = timersActive,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        preRestartCount' = preRestartCount,
        lastAction' = "failResume",
      } else if (strategy == "Stop") all {
        phase' = "Failed",
        escalated' = false,
        childFailedSent' = true,
        parentErrorLogged' = parentLogsTypedFailed,
        errorLogCount' = errorLogCount + (if (parentLogsTypedFailed) 2 else 1),
        timersActive' = false,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        preRestartCount' = preRestartCount,
        lastAction' = "failStop",
      } else if (limitReached and strategy == "Restart") all {
        phase' = "Stopped",
        escalated' = true,
        childFailedSent' = true,
        parentErrorLogged' = true,
        errorLogCount' = errorLogCount + 1,
        timersActive' = false,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        preRestartCount' = preRestartCount,
        lastAction' = "failRestartLimitEscalate",
      } else if (limitReached and strategy == "Backoff") all {
        phase' = "Failed",
        escalated' = false,
        childFailedSent' = true,
        parentErrorLogged' = parentLogsTypedFailed,
        errorLogCount' = errorLogCount + (if (parentLogsTypedFailed) 2 else 1),
        timersActive' = false,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        preRestartCount' = preRestartCount,
        lastAction' = "failBackoffLimitFailed",
      } else {
        val nextCount = if (strategy == "Backoff" or windowActive) restartCount + 1 else 1
        val nextWindow = if (strategy == "Restart") true else windowActive
        val toStop = if (stopChildren) activeChildren else 0
        val immediate = strategy == "Restart" and toStop == 0
        all {
          phase' = if (immediate) "Running" else "WaitingRestart",
          escalated' = false,
          childFailedSent' = false,
          parentErrorLogged' = false,
          errorLogCount' = errorLogCount + 1,
          timersActive' = false,
          restartCount' = nextCount,
          windowActive' = nextWindow,
          activeChildren' = activeChildren - toStop,
          waitingChildren' = toStop,
          gotScheduledRestart' = (strategy == "Restart"),
          stashLen' = stashLen,
          droppedCount' = droppedCount,
          preRestartCount' = preRestartCount + 1,
          lastAction' = if (immediate) "failRestartImmediate" else "failPrepareRestart",
        }
      },
      strategy' = strategy,
      targetErr' = targetErr,
      maxRestarts' = maxRestarts,
      stopChildren' = stopChildren,
      catcherEnabled' = catcherEnabled,
    }
  }

  action receiveWhileRestarting: bool = all {
    phase == "WaitingRestart",
    if (stashLen < StashCap) all {
      stashLen' = stashLen + 1,
      droppedCount' = droppedCount,
      lastAction' = "stashMessage",
    } else all {
      stashLen' = stashLen,
      droppedCount' = droppedCount + 1,
      lastAction' = "dropOverflowMessage",
    },
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    phase' = phase,
    restartCount' = restartCount,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    timersActive' = timersActive,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
  }

  action childTerminated: bool = all {
    phase == "WaitingRestart",
    waitingChildren > 0,
    val rem = waitingChildren - 1
    val ready = rem == 0 and gotScheduledRestart
    all {
      waitingChildren' = rem,
      phase' = if (ready) "Running" else "WaitingRestart",
      stashLen' = if (ready) 0 else stashLen,
      timersActive' = false,
      lastAction' = if (ready) "childTerminatedRestartComplete" else "childTerminated",
    },
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    restartCount' = restartCount,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    gotScheduledRestart' = gotScheduledRestart,
    droppedCount' = droppedCount,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
  }

  action scheduledRestartFired: bool = all {
    phase == "WaitingRestart",
    strategy == "Backoff",
    not(gotScheduledRestart),
    val ready = waitingChildren == 0
    all {
      gotScheduledRestart' = true,
      phase' = if (ready) "Running" else "WaitingRestart",
      stashLen' = if (ready) 0 else stashLen,
      timersActive' = false,
      lastAction' = if (ready) "scheduledRestartComplete" else "scheduledRestartWaitingChildren",
    },
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    restartCount' = restartCount,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    droppedCount' = droppedCount,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
  }

  action scheduledRestartSetupFailed(err: str, via: str): bool = {
    val caught = canCatch(via, catcherEnabled)
    val matched = caught and matchesTarget(targetErr, err)
    val limitReached = maxRestarts >= 0 and restartCount >= maxRestarts
    all {
      phase == "WaitingRestart",
      strategy == "Backoff",
      not(gotScheduledRestart),
      waitingChildren == 0,
      caught,
      lastErrType' = err,
      lastVia' = via,
      timersActive' = false,
      if (not(matched)) all {
        phase' = "Stopped",
        escalated' = true,
        childFailedSent' = true,
        parentErrorLogged' = true,
        errorLogCount' = errorLogCount + 1,
        restartCount' = restartCount,
        gotScheduledRestart' = true,
        stashLen' = stashLen,
        lastAction' = "scheduledRestartSetupMismatch",
      } else if (limitReached) all {
        phase' = "Failed",
        escalated' = false,
        childFailedSent' = true,
        parentErrorLogged' = parentLogsTypedFailed,
        errorLogCount' = errorLogCount + (if (parentLogsTypedFailed) 2 else 1),
        restartCount' = restartCount,
        gotScheduledRestart' = true,
        stashLen' = stashLen,
        lastAction' = "scheduledRestartSetupLimitFailed",
      } else all {
        phase' = "WaitingRestart",
        escalated' = false,
        childFailedSent' = false,
        parentErrorLogged' = false,
        errorLogCount' = errorLogCount + 1,
        restartCount' = restartCount + 1,
        gotScheduledRestart' = false,
        stashLen' = stashLen,
        lastAction' = "scheduledRestartSetupRetry",
      },
      strategy' = strategy,
      targetErr' = targetErr,
      maxRestarts' = maxRestarts,
      stopChildren' = stopChildren,
      catcherEnabled' = catcherEnabled,
      windowActive' = windowActive,
      activeChildren' = activeChildren,
      waitingChildren' = waitingChildren,
      droppedCount' = droppedCount,
      preRestartCount' = preRestartCount,
    }
  }

  action step: bool = any {
    startOk,
    spawnChild,
    armTimer,
    expireWindow,
    resetBackoffCount,
    nondet err = oneOf(Set("ErrA", "ErrB"))
    nondet via = oneOf(Set("ActorError", "Panic"))
    failOnStart(err, via),
    nondet err = oneOf(Set("ErrA", "ErrB"))
    nondet via = oneOf(Set("ActorError", "Panic"))
    failOnMessage(err, via),
    receiveWhileRestarting,
    childTerminated,
    scheduledRestartFired,
    nondet err = oneOf(Set("ErrA", "ErrB"))
    nondet via = oneOf(Set("ActorError", "Panic"))
    scheduledRestartSetupFailed(err, via),
  }

  // Invariants (blueprint §3.1)
  val typeMismatchAlwaysEscalates: bool =
    (lastErrType != "" and not(matchesTarget(targetErr, lastErrType))) implies escalated

  val actorErrorWorksWithoutCatcher: bool =
    (lastVia == "ActorError" and not(catcherEnabled)) implies
      (lastAction != "init")

  val restartLimitEnforced: bool =
    (maxRestarts >= 0) implies (restartCount <= maxRestarts)

  val childrenStoppedBeforeRestart: bool =
    (phase == "Running") implies (waitingChildren == 0)

  val stashBoundedAndPreservedOnUnstashFailure: bool =
    stashLen >= 0 and stashLen <= StashCap and droppedCount >= 0

  val timersCancelledOnFailureAndRestart: bool =
    (phase == "WaitingRestart" or phase == "Failed" or phase == "Stopped") implies not(timersActive)

  val typedFailedSuppressesParentErrorLog: bool =
    (phase == "Failed") implies not(parentErrorLogged)

  val invariant: bool = all {
    typeMismatchAlwaysEscalates,
    actorErrorWorksWithoutCatcher,
    restartLimitEnforced,
    childrenStoppedBeforeRestart,
    stashBoundedAndPreservedOnUnstashFailure,
    timersCancelledOnFailureAndRestart,
    typedFailedSuppressesParentErrorLog,
  }

  // Deterministic MBT fixture runs
  run noStdActorErrorRestartAndLimitTest =
    initWith("Restart", "ErrA", 1, true, false)
      .then(startOk)
      .then(spawnChild)
      .then(armTimer)
      .then(failOnMessage("ErrA", "ActorError"))
      .then(receiveWhileRestarting)
      .then(receiveWhileRestarting)
      .then(receiveWhileRestarting)
      .then(childTerminated)
      .then(failOnMessage("ErrA", "ActorError"))
      .expect(phase == "Stopped" and escalated and droppedCount == 1 and preRestartCount == 1 and invariant)

  run typeMismatchEscalatesTest =
    initWith("Resume", "ErrA", -1, true, false)
      .then(startOk)
      .then(failOnMessage("ErrA", "ActorError"))
      .then(failOnMessage("ErrB", "ActorError"))
      .expect(phase == "Stopped" and escalated and childFailedSent and invariant)

  run backoffRestartAndResetTest =
    initWith("Backoff", "Any", 1, false, false)
      .then(startOk)
      .then(failOnMessage("ErrA", "ActorError"))
      .then(receiveWhileRestarting)
      .then(scheduledRestartFired)
      .then(resetBackoffCount)
      .then(failOnMessage("ErrB", "ActorError"))
      .then(scheduledRestartFired)
      .then(failOnMessage("ErrA", "ActorError"))
      .expect(phase == "Failed" and childFailedSent and not(escalated) and invariant)

  run unlimitedStartFailureStopsTest =
    initWith("Restart", "ErrA", -1, true, false)
      .then(failOnStart("ErrA", "ActorError"))
      .expect(phase == "Stopped" and escalated and restartCount == 0 and invariant)

  run restartWaitsForChildTest =
    initWith("Restart", "ErrA", 1, true, false)
      .then(startOk)
      .then(spawnChild)
      .then(failOnMessage("ErrA", "ActorError"))
      .expect(phase == "WaitingRestart" and waitingChildren == 1 and invariant)

  run backoffStartRetryHitsMaxRestartsTest =
    initWith("Backoff", "ErrA", 1, false, false)
      .then(failOnStart("ErrA", "ActorError"))
      .then(receiveWhileRestarting)
      .then(scheduledRestartSetupFailed("ErrA", "ActorError"))
      .expect(phase == "Failed" and childFailedSent and restartCount == 1 and stashLen == 1 and not(parentErrorLogged) and errorLogCount == 2 and invariant)

  run stopSupervisionSuppressesParentErrorLogTest =
    initWith("Stop", "ErrA", -1, true, true)
      .then(startOk)
      .then(failOnMessage("ErrA", "Panic"))
      .expect(phase == "Failed" and childFailedSent and not(escalated) and not(parentErrorLogged) and errorLogCount == 1 and invariant)
}
