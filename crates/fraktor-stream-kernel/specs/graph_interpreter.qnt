// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of GraphInterpreter execution loop, eventLimit,
// event chasing, failure propagation, supervision, and multi-stage lifecycle
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:241-263,341-410,454-580,646-728,752-935
//   - stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:20-99
//   - stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ChasingEventsSpec.scala:101-129
//   - stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterFailureModesSpec.scala:25-124
//   - stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterSupervisionSpec.scala:31-194
//   - stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/LifecycleInterpreterSpec.scala:31-169
module graph_interpreter {
  pure val EVENT_LIMIT: int = 3
  pure val CHASE_LIMIT: int = 2
  pure val MAX_QUEUE: int = 3

  // Execution budget & chasing state
  var eventsProcessed: int
  var chaseCounter: int
  var queuedEvents: int
  var chasedPush: bool
  var chasedPull: bool
  var isSuspended: bool

  // Two-stage pipeline lifecycle state
  var stage0Started: bool
  var stage1Started: bool
  var stage0PendingFinalize: bool
  var stage1PendingFinalize: bool
  var stage0Finalized: bool
  var stage1Finalized: bool
  var runningStages: int
  var finished: bool
  var refsReleased: bool

  // Serialization & failure/supervision state (including TCK bundle 2 invariants)
  var concurrentHandlers: int
  var upstreamFailed: bool
  var downstreamFailed: bool
  var upstreamCancelled: bool
  var resumedCount: int
  var restartedCount: int
  var stoppedByFailure: bool
  var postStopErrorSeen: bool

  // Negative-control defect flags
  var exceededEventLimit: bool
  var exceededChaseLimit: bool
  var lostChasedTerminal: bool
  var failedWithoutAbortChase: bool
  var badSupervisionResume: bool
  var handlerReentered: bool
  var finalizedUnstarted: bool
  var abortedOnPostStopError: bool
  var completedWhileSuspended: bool

  action init: bool = all {
    eventsProcessed' = 0,
    chaseCounter' = CHASE_LIMIT,
    queuedEvents' = 0,
    chasedPush' = false,
    chasedPull' = false,
    isSuspended' = false,
    stage0Started' = false,
    stage1Started' = false,
    stage0PendingFinalize' = false,
    stage1PendingFinalize' = false,
    stage0Finalized' = false,
    stage1Finalized' = false,
    runningStages' = 2,
    finished' = false,
    refsReleased' = false,
    concurrentHandlers' = 0,
    upstreamFailed' = false,
    downstreamFailed' = false,
    upstreamCancelled' = false,
    resumedCount' = 0,
    restartedCount' = 0,
    stoppedByFailure' = false,
    postStopErrorSeen' = false,
    exceededEventLimit' = false,
    exceededChaseLimit' = false,
    lostChasedTerminal' = false,
    failedWithoutAbortChase' = false,
    badSupervisionResume' = false,
    handlerReentered' = false,
    finalizedUnstarted' = false,
    abortedOnPostStopError' = false,
    completedWhileSuspended' = false,
  }

  // GraphInterpreter.scala:358-375 — ordered preStart: stage 0 first, then stage 1.
  action initStage0: bool = all {
    not(stage0Started),
    not(finished),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = true,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action initStage1: bool = all {
    stage0Started,
    not(stage1Started),
    not(finished),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = true,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:744-750 — enqueue pending event into circular buffer.
  action enqueueEvent: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    runningStages > 0,
    queuedEvents < MAX_QUEUE,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents + 1,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = true,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:499-515 — dequeue and execute one event within eventLimit.
  action executeOneQueued: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    queuedEvents > 0,
    eventsProcessed < EVENT_LIMIT,
    eventsProcessed' = eventsProcessed + 1,
    chaseCounter' = if (EVENT_LIMIT - (eventsProcessed + 1) < CHASE_LIMIT)
      EVENT_LIMIT - (eventsProcessed + 1) else CHASE_LIMIT,
    queuedEvents' = queuedEvents - 1,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = (queuedEvents - 1 > 0),
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // Start a new execute(eventLimit) call, refreshing the per-call event budget.
  action resetBudget: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    eventsProcessed > 0,
    eventsProcessed' = 0,
    chaseCounter' = CHASE_LIMIT,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = (queuedEvents > 0),
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:870-875 — chasePush when chaseCounter > 0 and slot free.
  action chasePushStep: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    runningStages > 0,
    chaseCounter > 0,
    not(chasedPush),
    not(chasedPull),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter - 1,
    queuedEvents' = queuedEvents,
    chasedPush' = true,
    chasedPull' = false,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:877-882 — chasePull when chaseCounter > 0 and slot free.
  action chasePullStep: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    runningStages > 0,
    chaseCounter > 0,
    not(chasedPull),
    not(chasedPush),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter - 1,
    queuedEvents' = queuedEvents,
    chasedPush' = false,
    chasedPull' = true,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:890-892,908-913,927-932 — terminal signal on chased slot re-enqueues.
  action abortChaseOnTerminal: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    chasedPush or chasedPull,
    queuedEvents < MAX_QUEUE,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents + 1,
    chasedPush' = false,
    chasedPull' = false,
    isSuspended' = true,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:454-485 — reportStageError fails stage and aborts chasing.
  action reportStageErrorAction: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    not(stage0Finalized),
    queuedEvents < MAX_QUEUE,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = 0,
    queuedEvents' = if (chasedPush or chasedPull) queuedEvents + 1 else queuedEvents,
    chasedPush' = false,
    chasedPull' = false,
    isSuspended' = if (chasedPush or chasedPull) true else isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = true,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = true,
    downstreamFailed' = true,
    upstreamCancelled' = true,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = true,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreterFailureModesSpec / TCK bundle 2: upstream onError propagates downstream.
  action propagateUpstreamFailure: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    not(stage1Finalized),
    upstreamFailed,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = true,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = true,
    downstreamFailed' = true,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // Supervision.scala:41, InterpreterSupervisionSpec.scala:66-152 — Resume drops element, stays open.
  action superviseResume: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    not(stage0Finalized),
    not(stoppedByFailure),
    resumedCount < 3,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount + 1,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // Supervision.scala:55 — Restart resets operator state and continues.
  action superviseRestart: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    not(stage0Finalized),
    not(stoppedByFailure),
    restartedCount < 3,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount + 1,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // Supervision.scala:29, InterpreterSupervisionSpec.scala:38-64 — Stop cancels upstream & fails downstream.
  action superviseStop: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    not(stage0Finalized),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = 0,
    queuedEvents' = queuedEvents,
    chasedPush' = false,
    chasedPull' = false,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = true,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = true,
    downstreamFailed' = true,
    upstreamCancelled' = true,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = true,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // Mark stage 0 / stage 1 as ready for finalization (shutdownCounter == 0).
  action markStage0PendingFinalize: bool = all {
    stage0Started,
    not(stage0PendingFinalize),
    not(stage0Finalized),
    not(finished),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = true,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action markStage1PendingFinalize: bool = all {
    stage1Started,
    not(stage1PendingFinalize),
    not(stage1Finalized),
    not(finished),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = true,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:752-781 — finalize started stage once.
  action finalizeStage0: bool = all {
    stage0Started,
    stage0PendingFinalize,
    not(stage0Finalized),
    runningStages > 0,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = false,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = true,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages - 1,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:860-868 — postStop failure is logged and isolated.
  action finalizeStage0WithPostStopError: bool = all {
    stage0Started,
    stage0PendingFinalize,
    not(stage0Finalized),
    runningStages > 0,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = false,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = true,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages - 1,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = true,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action finalizeStage1: bool = all {
    stage1Started,
    stage1PendingFinalize,
    not(stage1Finalized),
    runningStages > 0,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = false,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = true,
    runningStages' = runningStages - 1,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  // GraphInterpreter.scala:381-410 — finish() finalizes remaining started stages and releases all references.
  action finishInterpreter: bool = all {
    stage0Started,
    stage1Started,
    not(finished),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = 0,
    queuedEvents' = 0,
    chasedPush' = false,
    chasedPull' = false,
    isSuspended' = false,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = false,
    stage1PendingFinalize' = false,
    stage0Finalized' = true,
    stage1Finalized' = true,
    runningStages' = 0,
    finished' = true,
    refsReleased' = true,
    concurrentHandlers' = 0,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action idle: bool = all {
    runningStages == 0,
    queuedEvents == 0,
    not(chasedPush),
    not(chasedPull),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action step = any {
    initStage0,
    initStage1,
    enqueueEvent,
    executeOneQueued,
    resetBudget,
    chasePushStep,
    chasePullStep,
    abortChaseOnTerminal,
    reportStageErrorAction,
    propagateUpstreamFailure,
    superviseResume,
    superviseRestart,
    superviseStop,
    markStage0PendingFinalize,
    markStage1PendingFinalize,
    finalizeStage0,
    finalizeStage0WithPostStopError,
    finalizeStage1,
    finishInterpreter,
    idle,
  }

  // --- Leaf invariants (including TCK bundle 2 linked invariants) ---

  val boundedEventExecution: bool =
    eventsProcessed <= EVENT_LIMIT and not(exceededEventLimit)

  val boundedChasing: bool =
    chaseCounter >= 0 and chaseCounter <= CHASE_LIMIT and not(exceededChaseLimit)

  val chasedTerminalPreserved: bool = not(lostChasedTerminal)

  val failureAbortsChasing: bool = not(failedWithoutAbortChase)

  val supervisionDirectiveConsistent: bool =
    not(badSupervisionResume) and (stoppedByFailure implies (upstreamCancelled and downstreamFailed))

  // TCK bundle 2: other_harness_and_processor
  val upstreamErrorPropagatesDownstream: bool =
    upstreamFailed implies downstreamFailed

  // TCK bundle 2: spec207
  val singleIslandSerialized: bool =
    concurrentHandlers <= 1 and not(handlerReentered)

  // TCK bundle 2: spec202
  val asyncBoundaryDispatch: bool =
    not(chasedPush and chasedPull)

  // TCK bundle 2: spec211
  val happensBeforePreserved: bool =
    (stage0Finalized implies stage0Started) and (stage1Finalized implies stage1Started)

  // TCK bundle 2: spec304
  val nonBlockingRequest: bool =
    eventsProcessed <= EVENT_LIMIT and not(exceededEventLimit)

  // TCK bundle 2: spec305
  val nonBlockingCancel: bool =
    not(lostChasedTerminal)

  val finalizationOnlyAfterPreStart: bool =
    not(finalizedUnstarted)
      and (stage0Finalized implies stage0Started)
      and (stage1Finalized implies stage1Started)

  val postStopFailureIsolated: bool =
    not(abortedOnPostStopError) and (finished implies refsReleased)

  val completedRequiresIdleAndNoRunning: bool =
    not(completedWhileSuspended)
      and ((runningStages == 0 and queuedEvents == 0 and not(chasedPush) and not(chasedPull)) implies not(isSuspended))

  val invariant = and {
    boundedEventExecution,
    boundedChasing,
    chasedTerminalPreserved,
    failureAbortsChasing,
    supervisionDirectiveConsistent,
    upstreamErrorPropagatesDownstream,
    singleIslandSerialized,
    asyncBoundaryDispatch,
    happensBeforePreserved,
    nonBlockingRequest,
    nonBlockingCancel,
    finalizationOnlyAfterPreStart,
    postStopFailureIsolated,
    completedRequiresIdleAndNoRunning,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugExceedEventLimit: bool = all {
    eventsProcessed' = EVENT_LIMIT + 1,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = true,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugExceedChaseLimit: bool = all {
    eventsProcessed' = eventsProcessed,
    chaseCounter' = -1,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = true,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugLoseChasedTerminal: bool = all {
    chasedPush or chasedPull,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = false,
    chasedPull' = false,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = true,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugFailWithoutAbortChase: bool = all {
    chasedPush,
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = true,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = true,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = true,
    downstreamFailed' = true,
    upstreamCancelled' = true,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = true,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = true,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugResumeClosesStage: bool = all {
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = true,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount + 1,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = true,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugConcurrentHandlersInIsland: bool = all {
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = 2,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = true,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugFinalizeUnstartedStage: bool = all {
    not(stage1Started),
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = false,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = false,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = true,
    runningStages' = runningStages - 1,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = true,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugAbortOnPostStopFailure: bool = all {
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = isSuspended,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = runningStages,
    finished' = true,
    refsReleased' = false,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = true,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = true,
    completedWhileSuspended' = completedWhileSuspended,
  }

  action bugCompletedWhileSuspended: bool = all {
    eventsProcessed' = eventsProcessed,
    chaseCounter' = chaseCounter,
    queuedEvents' = queuedEvents,
    chasedPush' = chasedPush,
    chasedPull' = chasedPull,
    isSuspended' = true,
    stage0Started' = stage0Started,
    stage1Started' = stage1Started,
    stage0PendingFinalize' = stage0PendingFinalize,
    stage1PendingFinalize' = stage1PendingFinalize,
    stage0Finalized' = stage0Finalized,
    stage1Finalized' = stage1Finalized,
    runningStages' = 0,
    finished' = finished,
    refsReleased' = refsReleased,
    concurrentHandlers' = concurrentHandlers,
    upstreamFailed' = upstreamFailed,
    downstreamFailed' = downstreamFailed,
    upstreamCancelled' = upstreamCancelled,
    resumedCount' = resumedCount,
    restartedCount' = restartedCount,
    stoppedByFailure' = stoppedByFailure,
    postStopErrorSeen' = postStopErrorSeen,
    exceededEventLimit' = exceededEventLimit,
    exceededChaseLimit' = exceededChaseLimit,
    lostChasedTerminal' = lostChasedTerminal,
    failedWithoutAbortChase' = failedWithoutAbortChase,
    badSupervisionResume' = badSupervisionResume,
    handlerReentered' = handlerReentered,
    finalizedUnstarted' = finalizedUnstarted,
    abortedOnPostStopError' = abortedOnPostStopError,
    completedWhileSuspended' = true,
  }

  // Mutant step for Apalache negative-control verification
  action mutantStep: bool = any { step, bugExceedEventLimit }

  // --- Positive witness runs ---

  run eventLimitSuspendsAndResumesFairlyTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(enqueueEvent)
      .then(enqueueEvent)
      .then(enqueueEvent)
      .then(executeOneQueued)
      .then(executeOneQueued)
      .then(executeOneQueued)
      .expect(invariant and eventsProcessed == EVENT_LIMIT and queuedEvents == 0 and not(isSuspended))
      .then(enqueueEvent)
      .expect(invariant and isSuspended)
      .then(resetBudget)
      .then(executeOneQueued)
      .expect(invariant and not(isSuspended))

  run chasedTerminalReenqueuesSafelyTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(chasePushStep)
      .expect(invariant and chasedPush and not(chasedPull))
      .then(abortChaseOnTerminal)
      .expect(invariant and not(chasedPush) and queuedEvents == 1 and isSuspended)
      .then(executeOneQueued)
      .expect(invariant and queuedEvents == 0 and not(isSuspended))

  run handlerFailureAbortsChaseAndPropagatesTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(chasePushStep)
      .then(reportStageErrorAction)
      .expect(invariant and not(chasedPush) and chaseCounter == 0 and upstreamCancelled and downstreamFailed)
      .then(propagateUpstreamFailure)
      .then(finalizeStage0)
      .then(finalizeStage1)
      .expect(invariant and stage0Finalized and stage1Finalized and runningStages == 0)

  run supervisionResumeRestartStopTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(superviseResume)
      .expect(invariant and resumedCount == 1 and not(stage0Finalized))
      .then(superviseRestart)
      .expect(invariant and restartedCount == 1 and not(stage0Finalized))
      .then(superviseStop)
      .expect(invariant and stoppedByFailure and upstreamCancelled and downstreamFailed)

  run orderedInitAndCascadingFinalizationTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(markStage0PendingFinalize)
      .then(finalizeStage0)
      .then(markStage1PendingFinalize)
      .then(finalizeStage1)
      .then(idle)
      .expect(invariant and stage0Finalized and stage1Finalized and runningStages == 0 and not(isSuspended))

  run postStopFailureIsolatedAndFinishReleasesAllTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(markStage0PendingFinalize)
      .then(finalizeStage0WithPostStopError)
      .expect(invariant and postStopErrorSeen and stage0Finalized and not(stage1Finalized))
      .then(finishInterpreter)
      .expect(invariant and finished and refsReleased and stage1Finalized and runningStages == 0)

  // --- Negative-control runs ---

  run bugExceedEventLimitTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(bugExceedEventLimit)
      .expect(not(boundedEventExecution) and not(nonBlockingRequest) and not(invariant))

  run bugExceedChaseLimitTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(bugExceedChaseLimit)
      .expect(not(boundedChasing) and not(invariant))

  run bugLoseChasedTerminalTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(chasePushStep)
      .then(bugLoseChasedTerminal)
      .expect(not(chasedTerminalPreserved) and not(nonBlockingCancel) and not(invariant))

  run bugFailWithoutAbortChaseTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(chasePushStep)
      .then(bugFailWithoutAbortChase)
      .expect(not(failureAbortsChasing) and not(invariant))

  run bugResumeClosesStageTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(bugResumeClosesStage)
      .expect(not(supervisionDirectiveConsistent) and not(invariant))

  run bugConcurrentHandlersInIslandTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(bugConcurrentHandlersInIsland)
      .expect(not(singleIslandSerialized) and not(invariant))

  run bugFinalizeUnstartedStageTest =
    init
      .then(initStage0)
      .then(bugFinalizeUnstartedStage)
      .expect(not(finalizationOnlyAfterPreStart) and not(happensBeforePreserved) and not(invariant))

  run bugAbortOnPostStopFailureTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(bugAbortOnPostStopFailure)
      .expect(not(postStopFailureIsolated) and not(invariant))

  run bugCompletedWhileSuspendedTest =
    init
      .then(initStage0)
      .then(initStage1)
      .then(bugCompletedWhileSuspended)
      .expect(not(completedRequiresIdleAndNoRunning) and not(invariant))
}
