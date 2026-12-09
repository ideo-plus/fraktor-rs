// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of AsyncCallback and MapAsync / MapAsyncUnordered /
// MapAsyncPartitioned / FoldAsync / ScanAsync / Sink.foreachAsync
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1433-1530
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:468-756,1321-1635
//   - stream/src/main/scala/org/apache/pekko/stream/MapAsyncPartitioned.scala:72-315
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:352-375
module async_callback_map {
  pure val MAX_PARALLELISM = 2
  pure val MAX_PRESTART = 2

  // AsyncCallback lifecycle: 0 = PreStart, 1 = Initialized, 2 = Stopped
  var cbPhase: int
  var preStartQueued: int
  var preStartDelivered: int
  var runningDelivered: int
  var handlerCalledAfterStop: bool
  var runningDeliveredBeforePreStart: bool
  var detachedFeedbackCount: int

  // MapAsync / MapAsyncUnordered / MapAsyncPartitioned / ScanAsync / FoldAsync bounded slots
  var inFlight: int
  var headReady: bool
  var secondReady: bool
  var part0Busy: bool
  var part1Busy: bool
  var samePartConcurrent: bool
  var emittedOutOfOrder: bool
  var deciderEvaluationsForHead: int
  var stageFailed: bool
  var scanZeroEmitted: bool
  var foldFinalEmitted: bool
  var upstreamDone: bool

  action init: bool = all {
    cbPhase' = 0,
    preStartQueued' = 0,
    preStartDelivered' = 0,
    runningDelivered' = 0,
    handlerCalledAfterStop' = false,
    runningDeliveredBeforePreStart' = false,
    detachedFeedbackCount' = 0,
    inFlight' = 0,
    headReady' = false,
    secondReady' = false,
    part0Busy' = false,
    part1Busy' = false,
    samePartConcurrent' = false,
    emittedOutOfOrder' = false,
    deciderEvaluationsForHead' = 0,
    stageFailed' = false,
    scanZeroEmitted' = false,
    foldFinalEmitted' = false,
    upstreamDone' = false,
  }

  // GraphStage.scala:1462-1530 — invoke before onStart queues event
  action cbInvokePreStart: bool = all {
    cbPhase == 0,
    preStartQueued < MAX_PRESTART,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued + 1,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // GraphStage.scala:1467-1478 — onStart flushes queued events before entering Initialized
  action cbOnStartFlush: bool = all {
    cbPhase == 0,
    cbPhase' = 1,
    preStartQueued' = 0,
    preStartDelivered' = preStartDelivered + preStartQueued,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // GraphStage.scala:1507 — invoke while Initialized delivers after preStart events
  action cbInvokeRunning: bool = all {
    cbPhase == 1,
    runningDelivered < 3,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered + 1,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // GraphStage.scala:1483-1506 — stop callback; subsequent invokeWithFeedback yields StreamDetachedException
  action cbStop: bool = all {
    cbPhase != 2,
    cbPhase' = 2,
    preStartQueued' = 0,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action cbInvokeAfterStopFeedback: bool = all {
    cbPhase == 2,
    detachedFeedbackCount < 3,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount + 1,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Ops.scala:1415-1475, MapAsyncPartitioned.scala:157-172 — push starts slot within parallelism and partition exclusivity
  action mapPushPartition0: bool = all {
    not(stageFailed),
    not(upstreamDone),
    inFlight < MAX_PARALLELISM,
    not(part0Busy),
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight + 1,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = true,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action mapPushPartition1: bool = all {
    not(stageFailed),
    not(upstreamDone),
    inFlight < MAX_PARALLELISM,
    not(part1Busy),
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight + 1,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = true,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Second slot completes before head slot
  action completeSecondSlot: bool = all {
    not(stageFailed),
    inFlight == 2,
    not(secondReady),
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = true,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Head slot completes normally
  action completeHeadSlot: bool = all {
    not(stageFailed),
    inFlight >= 1,
    not(headReady),
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = true,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Ordered emit pops head only when headReady is true
  action emitHeadOrdered: bool = all {
    not(stageFailed),
    inFlight >= 1,
    headReady,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight - 1,
    headReady' = secondReady,
    secondReady' = false,
    part0Busy' = false,
    part1Busy' = if (inFlight == 1) false else part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = 0,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Ops.scala:1503-1620 — Unordered emit pops any ready slot
  action emitUnordered: bool = all {
    not(stageFailed),
    inFlight >= 1,
    secondReady,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight - 1,
    headReady' = headReady,
    secondReady' = false,
    part0Busy' = part0Busy,
    part1Busy' = false,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Ops.scala:1329-1337,1403-1408 — Fail-fast on Stop with single cached decider evaluation
  action failSlotStop: bool = all {
    not(stageFailed),
    inFlight >= 1,
    deciderEvaluationsForHead == 0,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = 1,
    stageFailed' = true,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  // Ops.scala:468-756 — ScanAsync emits zero first; FoldAsync emits final only after upstreamDone and inFlight == 0
  action emitScanZero: bool = all {
    not(stageFailed),
    not(scanZeroEmitted),
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = true,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action completeUpstreamAndFold: bool = all {
    not(stageFailed),
    not(upstreamDone),
    inFlight == 0,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = true,
    upstreamDone' = true,
  }

  action idle: bool = all {
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action step: bool = any {
    cbInvokePreStart,
    cbOnStartFlush,
    cbInvokeRunning,
    cbStop,
    cbInvokeAfterStopFeedback,
    mapPushPartition0,
    mapPushPartition1,
    completeSecondSlot,
    completeHeadSlot,
    emitHeadOrdered,
    emitUnordered,
    failSlotStop,
    emitScanZero,
    completeUpstreamAndFold,
    idle,
  }

  // --- Invariants ---
  val preStartDeliveredBeforeRunning = not(runningDeliveredBeforePreStart)
  val noHandlerAfterStop = not(handlerCalledAfterStop)
  val inFlightLeqParallelism = inFlight >= 0 and inFlight <= MAX_PARALLELISM
  val orderedOutputPreservesSeq = not(emittedOutOfOrder)
  val partitionExclusivity = not(samePartConcurrent)
  val deciderCalledAtMostOncePerSlot = deciderEvaluationsForHead <= 1
  val foldEmitsOnlyWhenDrained = foldFinalEmitted implies (upstreamDone and inFlight == 0)

  val invariant = and {
    preStartDeliveredBeforeRunning,
    noHandlerAfterStop,
    inFlightLeqParallelism,
    orderedOutputPreservesSeq,
    partitionExclusivity,
    deciderCalledAtMostOncePerSlot,
    foldEmitsOnlyWhenDrained,
  }

  // --- Negative-control bug actions (not in step) ---
  action bugSkipPreStartFlushOrder: bool = all {
    cbPhase == 0,
    preStartQueued > 0,
    cbPhase' = 1,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered + 1,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = true,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action bugInvokeAfterStop: bool = all {
    cbPhase == 2,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered + 1,
    handlerCalledAfterStop' = true,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action bugExceedParallelism: bool = all {
    inFlight == MAX_PARALLELISM,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight + 1,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action bugEmitOutOfOrder: bool = all {
    inFlight == 2,
    not(headReady),
    secondReady,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight - 1,
    headReady' = headReady,
    secondReady' = false,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = true,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action bugStartSamePartitionConcurrently: bool = all {
    part0Busy,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = true,
    part1Busy' = part1Busy,
    samePartConcurrent' = true,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action bugCallDeciderTwice: bool = all {
    deciderEvaluationsForHead == 1,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = 2,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = foldFinalEmitted,
    upstreamDone' = upstreamDone,
  }

  action bugFoldEmitWhileInFlight: bool = all {
    inFlight >= 1,
    cbPhase' = cbPhase,
    preStartQueued' = preStartQueued,
    preStartDelivered' = preStartDelivered,
    runningDelivered' = runningDelivered,
    handlerCalledAfterStop' = handlerCalledAfterStop,
    runningDeliveredBeforePreStart' = runningDeliveredBeforePreStart,
    detachedFeedbackCount' = detachedFeedbackCount,
    inFlight' = inFlight,
    headReady' = headReady,
    secondReady' = secondReady,
    part0Busy' = part0Busy,
    part1Busy' = part1Busy,
    samePartConcurrent' = samePartConcurrent,
    emittedOutOfOrder' = emittedOutOfOrder,
    deciderEvaluationsForHead' = deciderEvaluationsForHead,
    stageFailed' = stageFailed,
    scanZeroEmitted' = scanZeroEmitted,
    foldFinalEmitted' = true,
    upstreamDone' = upstreamDone,
  }

  action mutantStep: bool = any { step, bugExceedParallelism }

  // --- Positive witness runs ---
  run asyncCallbackOrderAndStopTest =
    init
      .then(cbInvokePreStart)
      .then(cbOnStartFlush)
      .then(cbInvokeRunning)
      .then(cbStop)
      .then(cbInvokeAfterStopFeedback)
      .expect(and {
        invariant,
        preStartDelivered == 1,
        runningDelivered == 1,
        detachedFeedbackCount == 1,
      })

  run mapAsyncOrderedAndUnorderedTest =
    init
      .then(mapPushPartition0)
      .then(mapPushPartition1)
      .then(completeSecondSlot)
      .then(completeHeadSlot)
      .then(emitHeadOrdered)
      .then(emitHeadOrdered)
      .then(emitScanZero)
      .then(completeUpstreamAndFold)
      .expect(and {
        invariant,
        inFlight == 0,
        scanZeroEmitted,
        foldFinalEmitted,
      })

  run mapAsyncUnorderedAndFailFastTest =
    init
      .then(mapPushPartition0)
      .then(mapPushPartition1)
      .then(completeSecondSlot)
      .then(emitUnordered)
      .then(failSlotStop)
      .expect(and {
        invariant,
        stageFailed,
        deciderEvaluationsForHead == 1,
      })

  // --- Negative-control runs ---
  run bugSkipPreStartFlushOrderTest =
    init
      .then(cbInvokePreStart)
      .then(bugSkipPreStartFlushOrder)
      .expect(not(preStartDeliveredBeforeRunning) and not(invariant))

  run bugInvokeAfterStopTest =
    init
      .then(cbStop)
      .then(bugInvokeAfterStop)
      .expect(not(noHandlerAfterStop) and not(invariant))

  run bugExceedParallelismTest =
    init
      .then(mapPushPartition0)
      .then(mapPushPartition1)
      .then(bugExceedParallelism)
      .expect(not(inFlightLeqParallelism) and not(invariant))

  run bugEmitOutOfOrderTest =
    init
      .then(mapPushPartition0)
      .then(mapPushPartition1)
      .then(completeSecondSlot)
      .then(bugEmitOutOfOrder)
      .expect(not(orderedOutputPreservesSeq) and not(invariant))

  run bugStartSamePartitionConcurrentlyTest =
    init
      .then(mapPushPartition0)
      .then(bugStartSamePartitionConcurrently)
      .expect(not(partitionExclusivity) and not(invariant))

  run bugCallDeciderTwiceTest =
    init
      .then(mapPushPartition0)
      .then(failSlotStop)
      .then(bugCallDeciderTwice)
      .expect(not(deciderCalledAtMostOncePerSlot) and not(invariant))

  run bugFoldEmitWhileInFlightTest =
    init
      .then(mapPushPartition0)
      .then(bugFoldEmitWhileInFlight)
      .expect(not(foldEmitsOnlyWhenDrained) and not(invariant))
}
