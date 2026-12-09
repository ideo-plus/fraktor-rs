// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of rate-decoupling operators:
// Buffer (OverflowStrategy 5 modes), Batch/Conflate, and Expand/Extrapolate
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/OverflowStrategy.scala:34-98
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:951-1319
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2428-2615
module rate_buffer_ops {
  // Operator mode fixed at init: 0 = Buffer, 1 = Batch/Conflate, 2 = Expand/Extrapolate
  var opMode: int
  // Overflow strategy (for Buffer): 0=DropHead, 1=DropTail, 2=DropBuffer, 3=Backpressure, 4=Fail
  var overflow: int
  // Stage phase: 0 = Running, 1 = Completed, 2 = Failed
  var phase: int
  // Buffer state (capacity fixed to 2)
  var bufLen: int
  var outAvailable: bool
  var inPulled: bool
  var upstreamDone: bool
  // Batch/Conflate state (max = 2)
  var batchLeft: int
  var hasAgg: bool
  var hasPending: bool
  // Expand/Extrapolate state
  var expandIterRem: int
  // Defect flags
  var droppedPendingOnFlush: bool
  var directBypassViolated: bool

  action init: bool =
    nondet mode = oneOf(Set(0, 1, 2))
    nondet ov = oneOf(Set(0, 1, 2, 3, 4))
    all {
      opMode' = mode,
      overflow' = ov,
      phase' = 0,
      bufLen' = 0,
      outAvailable' = false,
      inPulled' = true,
      upstreamDone' = false,
      batchLeft' = 2,
      hasAgg' = false,
      hasPending' = false,
      expandIterRem' = 0,
      droppedPendingOnFlush' = false,
      directBypassViolated' = false,
    }

  // Ops.scala:1023-1033 — Buffer direct passthrough when out is already available.
  action bufPushDirect: bool = all {
    opMode == 0,
    phase == 0,
    inPulled,
    outAvailable,
    bufLen == 0,
    opMode' = opMode,
    overflow' = overflow,
    phase' = 0,
    bufLen' = 0,
    outAvailable' = false,
    inPulled' = true,
    upstreamDone' = upstreamDone,
    batchLeft' = batchLeft,
    hasAgg' = hasAgg,
    hasPending' = hasPending,
    expandIterRem' = expandIterRem,
    droppedPendingOnFlush' = droppedPendingOnFlush,
    directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:961-1017 — Buffer enqueue with 5 OverflowStrategy modes (cap = 2).
  action bufEnqueue: bool = all {
    opMode == 0,
    phase == 0,
    inPulled,
    not(outAvailable),
    opMode' = opMode,
    overflow' = overflow,
    phase' = if (overflow == 4 and bufLen == 2) 2 else 0,
    bufLen' =
      if (bufLen < 2) bufLen + 1
      else if (overflow == 2) 1
      else if (overflow == 0 or overflow == 1) 2
      else bufLen,
    outAvailable' = false,
    inPulled' =
      if (overflow == 4 and bufLen == 2) false
      else if (overflow == 3 and bufLen + 1 >= 2) false
      else true,
    upstreamDone' = upstreamDone,
    batchLeft' = batchLeft,
    hasAgg' = hasAgg,
    hasPending' = hasPending,
    expandIterRem' = expandIterRem,
    droppedPendingOnFlush' = droppedPendingOnFlush,
    directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:1036-1043 — Buffer downstream pull drains one element or marks outAvailable.
  action bufPull: bool = all {
    opMode == 0,
    phase == 0,
    opMode' = opMode,
    overflow' = overflow,
    phase' = if (upstreamDone and bufLen <= 1) 1 else 0,
    bufLen' = if (bufLen > 0) bufLen - 1 else 0,
    outAvailable' = if (bufLen == 0 and not(upstreamDone)) true else false,
    inPulled' = if (upstreamDone) false else true,
    upstreamDone' = upstreamDone,
    batchLeft' = batchLeft,
    hasAgg' = hasAgg,
    hasPending' = hasPending,
    expandIterRem' = expandIterRem,
    droppedPendingOnFlush' = droppedPendingOnFlush,
    directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:1045-1047 — Buffer upstream completion completes only when buffer is empty.
  action bufUpstreamComplete: bool = all {
    opMode == 0,
    phase == 0,
    not(upstreamDone),
    opMode' = opMode,
    overflow' = overflow,
    phase' = if (bufLen == 0) 1 else 0,
    bufLen' = bufLen,
    outAvailable' = outAvailable,
    inPulled' = false,
    upstreamDone' = true,
    batchLeft' = batchLeft,
    hasAgg' = hasAgg,
    hasPending' = hasPending,
    expandIterRem' = expandIterRem,
    droppedPendingOnFlush' = droppedPendingOnFlush,
    directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:1109-1195 — Batch/Conflate seeds or aggregates within budget (cost = 1).
  action batchPushAggregate: bool = all {
    opMode == 1,
    phase == 0,
    inPulled,
    not(hasPending),
    batchLeft >= 1,
    opMode' = opMode,
    overflow' = overflow,
    phase' = 0,
    bufLen' = bufLen,
    outAvailable' = outAvailable,
    inPulled' = true,
    upstreamDone' = upstreamDone,
    batchLeft' = batchLeft - 1,
    hasAgg' = true,
    hasPending' = false,
    expandIterRem' = expandIterRem,
    droppedPendingOnFlush' = droppedPendingOnFlush,
    directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:1160-1195 — Batch defers element to pending and backpressures when budget exhausted.
  action batchPushDeferPending: bool = all {
    opMode == 1,
    phase == 0,
    inPulled,
    hasAgg,
    not(hasPending),
    batchLeft == 0,
    opMode' = opMode,
    overflow' = overflow,
    phase' = 0,
    bufLen' = bufLen,
    outAvailable' = outAvailable,
    inPulled' = false,
    upstreamDone' = upstreamDone,
    batchLeft' = 0,
    hasAgg' = true,
    hasPending' = true,
    expandIterRem' = expandIterRem,
    droppedPendingOnFlush' = droppedPendingOnFlush,
    directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:1079-1105 — Batch flushes agg on downstream pull and reseeds from pending if present.
  action batchPullFlush: bool = all {
    opMode == 1,
    phase == 0,
    hasAgg,
    opMode' = opMode,
    overflow' = overflow,
    phase' = 0,
    bufLen' = bufLen,
    outAvailable' = false,
    inPulled' = true,
    upstreamDone' = upstreamDone,
    batchLeft' = if (hasPending) 1 else 2,
    hasAgg' = hasPending,
    hasPending' = false,
    expandIterRem' = expandIterRem,
    droppedPendingOnFlush' = droppedPendingOnFlush,
    directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:1219-1319 — Expand receives upstream element and installs iterator of length 2.
  action expandPush: bool = all {
    opMode == 2,
    phase == 0,
    inPulled,
    expandIterRem == 0,
    opMode' = opMode,
    overflow' = overflow,
    phase' = 0,
    bufLen' = bufLen,
    outAvailable' = outAvailable,
    inPulled' = false,
    upstreamDone' = upstreamDone,
    batchLeft' = batchLeft,
    hasAgg' = hasAgg,
    hasPending' = hasPending,
    expandIterRem' = 2,
    droppedPendingOnFlush' = droppedPendingOnFlush,
    directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:1265-1300 — Expand emits from current iterator; pulls upstream only when exhausted.
  action expandPullFromIter: bool = all {
    opMode == 2,
    phase == 0,
    expandIterRem > 0,
    opMode' = opMode,
    overflow' = overflow,
    phase' = if (upstreamDone and expandIterRem == 1) 1 else 0,
    bufLen' = bufLen,
    outAvailable' = false,
    inPulled' = if (expandIterRem == 1 and not(upstreamDone)) true else false,
    upstreamDone' = upstreamDone,
    batchLeft' = batchLeft,
    hasAgg' = hasAgg,
    hasPending' = hasPending,
    expandIterRem' = expandIterRem - 1,
    droppedPendingOnFlush' = droppedPendingOnFlush,
    directBypassViolated' = directBypassViolated,
  }

  // Ops.scala:1280-1315 — Expand upstream complete waits until current iterator drains.
  action expandUpstreamComplete: bool = all {
    opMode == 2,
    phase == 0,
    not(upstreamDone),
    opMode' = opMode,
    overflow' = overflow,
    phase' = if (expandIterRem == 0) 1 else 0,
    bufLen' = bufLen,
    outAvailable' = outAvailable,
    inPulled' = false,
    upstreamDone' = true,
    batchLeft' = batchLeft,
    hasAgg' = hasAgg,
    hasPending' = hasPending,
    expandIterRem' = expandIterRem,
    droppedPendingOnFlush' = droppedPendingOnFlush,
    directBypassViolated' = directBypassViolated,
  }

  action idle: bool = all {
    phase != 0,
    opMode' = opMode,
    overflow' = overflow,
    phase' = phase,
    bufLen' = bufLen,
    outAvailable' = outAvailable,
    inPulled' = inPulled,
    upstreamDone' = upstreamDone,
    batchLeft' = batchLeft,
    hasAgg' = hasAgg,
    hasPending' = hasPending,
    expandIterRem' = expandIterRem,
    droppedPendingOnFlush' = droppedPendingOnFlush,
    directBypassViolated' = directBypassViolated,
  }

  action step = any {
    bufPushDirect,
    bufEnqueue,
    bufPull,
    bufUpstreamComplete,
    batchPushAggregate,
    batchPushDeferPending,
    batchPullFlush,
    expandPush,
    expandPullFromIter,
    expandUpstreamComplete,
    idle,
  }

  // --- Leaf invariants ---

  val bufferSizeNeverExceedsCap: bool =
    (opMode == 0) implies (bufLen >= 0 and bufLen <= 2)

  val bufferDirectPassthrough: bool = not(directBypassViolated)

  val bufferDrainsBeforeComplete: bool =
    (opMode == 0 and phase == 1) implies (bufLen == 0)

  val backpressureStopsPullWhenFull: bool =
    (opMode == 0 and overflow == 3 and bufLen == 2) implies not(inPulled)

  val batchPendingBackpressures: bool =
    (opMode == 1 and hasPending) implies not(inPulled)

  val batchPreservesPendingOnFlush: bool = not(droppedPendingOnFlush)

  val expandNeverOverPulls: bool =
    (opMode == 2 and expandIterRem > 0) implies not(inPulled)

  val invariant = and {
    bufferSizeNeverExceedsCap,
    bufferDirectPassthrough,
    bufferDrainsBeforeComplete,
    backpressureStopsPullWhenFull,
    batchPendingBackpressures,
    batchPreservesPendingOnFlush,
    expandNeverOverPulls,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugBufferEnqueueWhenOutAvailable: bool = all {
    opMode == 0,
    outAvailable,
    opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = bufLen + 1,
    outAvailable' = true, inPulled' = true, upstreamDone' = upstreamDone,
    batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending,
    expandIterRem' = expandIterRem, droppedPendingOnFlush' = false,
    directBypassViolated' = true,
  }

  action bugBackpressurePullsWhenFull: bool = all {
    opMode == 0,
    overflow == 3,
    bufLen == 2,
    opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = 2,
    outAvailable' = false, inPulled' = true, upstreamDone' = upstreamDone,
    batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending,
    expandIterRem' = expandIterRem, droppedPendingOnFlush' = false,
    directBypassViolated' = false,
  }

  action bugBufferCompleteDropsQueued: bool = all {
    opMode == 0,
    bufLen > 0,
    opMode' = opMode, overflow' = overflow, phase' = 1, bufLen' = bufLen,
    outAvailable' = false, inPulled' = false, upstreamDone' = true,
    batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending,
    expandIterRem' = expandIterRem, droppedPendingOnFlush' = false,
    directBypassViolated' = false,
  }

  action bugBatchDropsPendingOnFlush: bool = all {
    opMode == 1,
    hasPending,
    opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = bufLen,
    outAvailable' = false, inPulled' = true, upstreamDone' = upstreamDone,
    batchLeft' = 2, hasAgg' = false, hasPending' = false,
    expandIterRem' = expandIterRem, droppedPendingOnFlush' = true,
    directBypassViolated' = false,
  }

  action bugExpandPullsWhileIterNonEmpty: bool = all {
    opMode == 2,
    expandIterRem > 0,
    opMode' = opMode, overflow' = overflow, phase' = 0, bufLen' = bufLen,
    outAvailable' = false, inPulled' = true, upstreamDone' = upstreamDone,
    batchLeft' = batchLeft, hasAgg' = hasAgg, hasPending' = hasPending,
    expandIterRem' = expandIterRem, droppedPendingOnFlush' = false,
    directBypassViolated' = false,
  }

  // --- Witness runs ---

  run bufferBackpressureAndDrainTest =
    all {
      opMode' = 0, overflow' = 3, phase' = 0, bufLen' = 0,
      outAvailable' = false, inPulled' = true, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, expandIterRem' = 0,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(bufPull)
      .then(bufPushDirect)
      .then(bufEnqueue)
      .then(bufEnqueue)
      .expect(not(inPulled) and bufLen == 2 and invariant)
      .then(bufUpstreamComplete)
      .then(bufPull)
      .then(bufPull)
      .expect(phase == 1 and bufLen == 0 and invariant)

  run batchDeferAndReseedTest =
    all {
      opMode' = 1, overflow' = 0, phase' = 0, bufLen' = 0,
      outAvailable' = false, inPulled' = true, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, expandIterRem' = 0,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(batchPushAggregate)
      .then(batchPushAggregate)
      .then(batchPushDeferPending)
      .expect(hasPending and not(inPulled) and invariant)
      .then(batchPullFlush)
      .expect(hasAgg and not(hasPending) and batchLeft == 1 and invariant)

  run expandDrainBeforeCompleteTest =
    all {
      opMode' = 2, overflow' = 0, phase' = 0, bufLen' = 0,
      outAvailable' = false, inPulled' = true, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, expandIterRem' = 0,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(expandPush)
      .then(expandUpstreamComplete)
      .expect(phase == 0 and expandIterRem == 2 and invariant)
      .then(expandPullFromIter)
      .then(expandPullFromIter)
      .expect(phase == 1 and expandIterRem == 0 and invariant)

  // --- Negative-control runs ---

  run bugBufferEnqueueWhenOutAvailableTest =
    all {
      opMode' = 0, overflow' = 0, phase' = 0, bufLen' = 0,
      outAvailable' = true, inPulled' = true, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, expandIterRem' = 0,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(bugBufferEnqueueWhenOutAvailable)
      .expect(not(bufferDirectPassthrough))

  run bugBackpressurePullsWhenFullTest =
    all {
      opMode' = 0, overflow' = 3, phase' = 0, bufLen' = 2,
      outAvailable' = false, inPulled' = false, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, expandIterRem' = 0,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(bugBackpressurePullsWhenFull)
      .expect(not(backpressureStopsPullWhenFull))

  run bugBufferCompleteDropsQueuedTest =
    all {
      opMode' = 0, overflow' = 0, phase' = 0, bufLen' = 1,
      outAvailable' = false, inPulled' = true, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, expandIterRem' = 0,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(bugBufferCompleteDropsQueued)
      .expect(not(bufferDrainsBeforeComplete))

  run bugBatchDropsPendingOnFlushTest =
    all {
      opMode' = 1, overflow' = 0, phase' = 0, bufLen' = 0,
      outAvailable' = false, inPulled' = false, upstreamDone' = false,
      batchLeft' = 0, hasAgg' = true, hasPending' = true, expandIterRem' = 0,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(bugBatchDropsPendingOnFlush)
      .expect(not(batchPreservesPendingOnFlush))

  run bugExpandPullsWhileIterNonEmptyTest =
    all {
      opMode' = 2, overflow' = 0, phase' = 0, bufLen' = 0,
      outAvailable' = false, inPulled' = false, upstreamDone' = false,
      batchLeft' = 2, hasAgg' = false, hasPending' = false, expandIterRem' = 2,
      droppedPendingOnFlush' = false, directBypassViolated' = false,
    }
      .then(bugExpandPullsWhileIterNonEmpty)
      .expect(not(expandNeverOverPulls))
}
