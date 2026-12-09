// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of TimerGraphStageLogic, Timers (Initial/Completion/Idle/
// BackpressureTimeout/DelayInitial/IdleInject), Delay, GroupedWeightedWithin,
// TakeWithin, DropWithin, and TickSource
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1952-2102
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:54-307
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1881-2287
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:244-284
module stream_timers_timeout {
  pure val MAX_WEIGHT = 3
  pure val MAX_NUMBER = 2
  pure val MAX_GEN = 3

  // TimerGraphStageLogic generation tracking
  var timerGen: int
  var activeGen: int
  var timerActive: bool
  var staleTimerFired: bool
  var onTimerCalls: int

  // Timeout / TakeWithin / DropWithin / IdleInject / TickSource
  var deadlinePassed: bool
  var stageFailedTimeout: bool
  var stageCompletedWindow: bool
  var emittedAfterTakeWithin: bool
  var injectedKeepAliveCount: int

  // GroupedWeightedWithin bounded state
  var bufWeight: int
  var bufCount: int
  var emittedEmptyGroup: bool
  var flushedGroups: int

  action init: bool = all {
    timerGen' = 0,
    activeGen' = 0,
    timerActive' = false,
    staleTimerFired' = false,
    onTimerCalls' = 0,
    deadlinePassed' = false,
    stageFailedTimeout' = false,
    stageCompletedWindow' = false,
    emittedAfterTakeWithin' = false,
    injectedKeepAliveCount' = 0,
    bufWeight' = 0,
    bufCount' = 0,
    emittedEmptyGroup' = false,
    flushedGroups' = 0,
  }

  // GraphStage.scala:1956-1985 — schedule timer increments generation
  action scheduleTimer: bool = all {
    timerGen < MAX_GEN,
    not(stageFailedTimeout),
    not(stageCompletedWindow),
    timerGen' = timerGen + 1,
    activeGen' = timerGen + 1,
    timerActive' = true,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
  }

  action cancelTimer: bool = all {
    timerActive,
    timerGen' = timerGen,
    activeGen' = 0,
    timerActive' = false,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
  }

  // Deliver matching generation timer
  action deliverActiveTimer: bool = all {
    timerActive,
    activeGen == timerGen,
    onTimerCalls < 3,
    timerGen' = timerGen,
    activeGen' = 0,
    timerActive' = false,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls + 1,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
  }

  // Timers.scala:54-209 — timeout expiry fails stage
  action timeoutExpire: bool = all {
    not(stageFailedTimeout),
    not(stageCompletedWindow),
    timerGen' = timerGen,
    activeGen' = 0,
    timerActive' = false,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = true,
    stageFailedTimeout' = true,
    stageCompletedWindow' = stageCompletedWindow,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
  }

  // Timers.scala:238-305 — IdleInject emits keepAlive element
  action keepAliveInject: bool = all {
    not(stageFailedTimeout),
    not(stageCompletedWindow),
    injectedKeepAliveCount < 2,
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount + 1,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
  }

  // Ops.scala:1881-2065 — GroupedWeightedWithin accumulate or flush at threshold
  action groupPushElem: bool = all {
    not(stageFailedTimeout),
    not(stageCompletedWindow),
    flushedGroups < 2,
    val nextW = bufWeight + 2
    val nextC = bufCount + 1
    val shouldFlush = nextW >= MAX_WEIGHT or nextC >= MAX_NUMBER
    all {
      timerGen' = timerGen,
      activeGen' = activeGen,
      timerActive' = timerActive,
      staleTimerFired' = staleTimerFired,
      onTimerCalls' = onTimerCalls,
      deadlinePassed' = deadlinePassed,
      stageFailedTimeout' = stageFailedTimeout,
      stageCompletedWindow' = stageCompletedWindow,
      emittedAfterTakeWithin' = emittedAfterTakeWithin,
      injectedKeepAliveCount' = injectedKeepAliveCount,
      bufWeight' = if (shouldFlush) 0 else nextW,
      bufCount' = if (shouldFlush) 0 else nextC,
      emittedEmptyGroup' = emittedEmptyGroup,
      flushedGroups' = if (shouldFlush) flushedGroups + 1 else flushedGroups,
    }
  }

  action groupTimerFlush: bool = all {
    not(stageFailedTimeout),
    not(stageCompletedWindow),
    bufCount > 0,
    flushedGroups < 2,
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = 0,
    bufCount' = 0,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups + 1,
  }

  // Ops.scala:2228-2287, GraphStages.scala:244-284 — TakeWithin deadline completes stage
  action takeWithinComplete: bool = all {
    not(stageFailedTimeout),
    not(stageCompletedWindow),
    timerGen' = timerGen,
    activeGen' = 0,
    timerActive' = false,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = true,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = true,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = 0,
    bufCount' = 0,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
  }

  action idle: bool = all {
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
  }

  action step: bool = any {
    scheduleTimer,
    cancelTimer,
    deliverActiveTimer,
    timeoutExpire,
    keepAliveInject,
    groupPushElem,
    groupTimerFlush,
    takeWithinComplete,
    idle,
  }

  // --- Invariants ---
  val staleOrCancelledGenNeverFires = not(staleTimerFired)
  val activeTimerHasValidGen = timerActive implies (activeGen == timerGen and activeGen > 0)
  val groupNeverEmitsEmpty = not(emittedEmptyGroup)
  val groupStaysBelowThresholdWhenBuffered = bufCount < MAX_NUMBER and bufWeight < MAX_WEIGHT
  val takeWithinStopsAfterDeadline = not(emittedAfterTakeWithin)

  val invariant = and {
    staleOrCancelledGenNeverFires,
    activeTimerHasValidGen,
    groupNeverEmitsEmpty,
    groupStaysBelowThresholdWhenBuffered,
    takeWithinStopsAfterDeadline,
  }

  // --- Negative-control bug actions ---
  action bugAcceptStaleTimerGen: bool = all {
    not(timerActive),
    timerGen > 0,
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    staleTimerFired' = true,
    onTimerCalls' = onTimerCalls + 1,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
  }

  action bugEmitEmptyGroupOnTimer: bool = all {
    bufCount == 0,
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = true,
    flushedGroups' = flushedGroups + 1,
  }

  action bugBufferOverflowWithoutFlush: bool = all {
    bufCount == 1,
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    emittedAfterTakeWithin' = emittedAfterTakeWithin,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight + 2,
    bufCount' = bufCount + 1,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
  }

  action bugEmitAfterTakeWithin: bool = all {
    stageCompletedWindow,
    timerGen' = timerGen,
    activeGen' = activeGen,
    timerActive' = timerActive,
    staleTimerFired' = staleTimerFired,
    onTimerCalls' = onTimerCalls,
    deadlinePassed' = deadlinePassed,
    stageFailedTimeout' = stageFailedTimeout,
    stageCompletedWindow' = stageCompletedWindow,
    emittedAfterTakeWithin' = true,
    injectedKeepAliveCount' = injectedKeepAliveCount,
    bufWeight' = bufWeight,
    bufCount' = bufCount,
    emittedEmptyGroup' = emittedEmptyGroup,
    flushedGroups' = flushedGroups,
  }

  action mutantStep: bool = any { step, bugAcceptStaleTimerGen }

  // --- Positive witness runs ---
  run timerScheduleCancelDeliverTest =
    init
      .then(scheduleTimer)
      .then(cancelTimer)
      .then(scheduleTimer)
      .then(deliverActiveTimer)
      .then(keepAliveInject)
      .expect(and {
        invariant,
        timerGen == 2,
        onTimerCalls == 1,
        injectedKeepAliveCount == 1,
      })

  run groupFlushAndTakeWithinTest =
    init
      .then(groupPushElem)
      .then(groupTimerFlush)
      .then(groupPushElem)
      .then(groupPushElem)
      .then(takeWithinComplete)
      .expect(and {
        invariant,
        flushedGroups == 2,
        stageCompletedWindow,
      })

  run timeoutExpireTest =
    init
      .then(scheduleTimer)
      .then(timeoutExpire)
      .expect(and {
        invariant,
        stageFailedTimeout,
        not(timerActive),
      })

  // --- Negative-control runs ---
  run bugAcceptStaleTimerGenTest =
    init
      .then(scheduleTimer)
      .then(cancelTimer)
      .then(bugAcceptStaleTimerGen)
      .expect(not(staleOrCancelledGenNeverFires) and not(invariant))

  run bugEmitEmptyGroupOnTimerTest =
    init
      .then(bugEmitEmptyGroupOnTimer)
      .expect(not(groupNeverEmitsEmpty) and not(invariant))

  run bugBufferOverflowWithoutFlushTest =
    init
      .then(groupPushElem)
      .then(bugBufferOverflowWithoutFlush)
      .expect(not(groupStaysBelowThresholdWhenBuffered) and not(invariant))

  run bugEmitAfterTakeWithinTest =
    init
      .then(takeWithinComplete)
      .then(bugEmitAfterTakeWithin)
      .expect(not(takeWithinStopsAfterDeadline) and not(invariant))
}
