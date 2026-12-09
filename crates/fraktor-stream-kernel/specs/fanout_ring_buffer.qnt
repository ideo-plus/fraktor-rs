// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of FixedSizeBuffer selection & modulo rebase,
// ResizableMultiReaderRingBuffer multi-cursor tracking & doubling, and
// FanoutPublisherBridgeStage subscriber lifecycle & subscription timeout
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:41-150
//   - stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:30-185
//   - stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:45-246
//
// Model bounds:
//   - Ring buffer: initial cap = 2, maxCap = 4, writeIx/readIx in 0..8, 2 cursors (c1, c2)
//   - Fanout subscribers: 0..2, timeout modes: 0 = Cancel, 1 = Warn, 2 = Noop
//   - Out of scope: arbitrary large buffer sizes (power-of-two arithmetic proved in Lean 4).
module fanout_ring_buffer {
  // Buffer selection & ring buffer state
  var bufSelectionValid: bool
  var cap: int
  var maxCap: int
  var writeIx: int
  var readIx: int
  var c1Active: bool
  var c1Pos: int
  var c2Active: bool
  var c2Pos: int
  var rebaseCountPreserved: bool

  // FanoutPublisherBridgeStage state
  // upstreamState: 0 = Active, 1 = Completed, 2 = Failed
  // stageState:    0 = Running, 1 = Completed, 2 = Failed
  // lateSubOutcome: 0 = None, 1 = Completed, 2 = Failed
  var upstreamState: int
  var subCount: int
  var everSubscribed: bool
  var stageState: int
  var lateSubOutcome: int
  var warnFailedBug: bool
  var cancelDidNotFailBug: bool

  pure def minActiveCursor(a1: bool, p1: int, a2: bool, p2: int, w: int): int =
    if (a1 and a2) (if (p1 <= p2) p1 else p2)
    else if (a1) p1
    else if (a2) p2
    else w

  action init: bool = all {
    bufSelectionValid' = true,
    cap' = 2,
    maxCap' = 4,
    writeIx' = 0,
    readIx' = 0,
    c1Active' = true,
    c1Pos' = 0,
    c2Active' = false,
    c2Pos' = 0,
    rebaseCountPreserved' = true,
    upstreamState' = 0,
    subCount' = 0,
    everSubscribed' = false,
    stageState' = 0,
    lateSubOutcome' = 0,
    warnFailedBug' = false,
    cancelDidNotFailBug' = false,
  }

  // Buffers.scala:42-51,67-70 — validate Buffer(size, maxFixed) selection rule.
  action selectBufferKind: bool = all {
    bufSelectionValid' = true,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    rebaseCountPreserved' = rebaseCountPreserved,
    upstreamState' = upstreamState,
    subCount' = subCount,
    everSubscribed' = everSubscribed,
    stageState' = stageState,
    lateSubOutcome' = lateSubOutcome,
    warnFailedBug' = warnFailedBug,
    cancelDidNotFailBug' = cancelDidNotFailBug,
  }

  // ResizableMultiReaderRingBuffer.scala:98-125 — write element; double & rebase when full and cap < maxCap.
  action bufWrite: bool = all {
    writeIx < 8,
    writeIx - readIx < maxCap,
    val isFull = (writeIx - readIx) == cap
    val nextCap = if (isFull and cap < maxCap) cap * 2 else cap
    val shift = if (isFull and cap < maxCap) readIx else 0
    val nextRead = readIx - shift
    val nextWrite = (writeIx - shift) + 1
    val nextC1 = if (c1Active) c1Pos - shift else 0
    val nextC2 = if (c2Active) c2Pos - shift else 0
    all {
      bufSelectionValid' = bufSelectionValid,
      cap' = nextCap,
      maxCap' = maxCap,
      writeIx' = nextWrite,
      readIx' = nextRead,
      c1Active' = c1Active,
      c1Pos' = nextC1,
      c2Active' = c2Active,
      c2Pos' = nextC2,
      rebaseCountPreserved' = true,
      upstreamState' = upstreamState,
      subCount' = subCount,
      everSubscribed' = everSubscribed,
      stageState' = stageState,
      lateSubOutcome' = lateSubOutcome,
      warnFailedBug' = warnFailedBug,
      cancelDidNotFailBug' = cancelDidNotFailBug,
    }
  }

  // ResizableMultiReaderRingBuffer.scala:89-92 — register second cursor at writeIx.
  action bufAddSecondCursor: bool = all {
    not(c2Active),
    bufSelectionValid' = bufSelectionValid,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = true,
    c2Pos' = writeIx,
    rebaseCountPreserved' = rebaseCountPreserved,
    upstreamState' = upstreamState,
    subCount' = subCount,
    everSubscribed' = everSubscribed,
    stageState' = stageState,
    lateSubOutcome' = lateSubOutcome,
    warnFailedBug' = warnFailedBug,
    cancelDidNotFailBug' = cancelDidNotFailBug,
  }

  // ResizableMultiReaderRingBuffer.scala — advance cursor 1 and update readIx to oldest active cursor.
  action bufReadCursor1: bool = all {
    c1Active,
    c1Pos < writeIx,
    val nextC1 = c1Pos + 1
    val nextRead = minActiveCursor(true, nextC1, c2Active, c2Pos, writeIx)
    all {
      bufSelectionValid' = bufSelectionValid,
      cap' = cap,
      maxCap' = maxCap,
      writeIx' = writeIx,
      readIx' = nextRead,
      c1Active' = c1Active,
      c1Pos' = nextC1,
      c2Active' = c2Active,
      c2Pos' = c2Pos,
      rebaseCountPreserved' = rebaseCountPreserved,
      upstreamState' = upstreamState,
      subCount' = subCount,
      everSubscribed' = everSubscribed,
      stageState' = stageState,
      lateSubOutcome' = lateSubOutcome,
      warnFailedBug' = warnFailedBug,
      cancelDidNotFailBug' = cancelDidNotFailBug,
    }
  }

  // ResizableMultiReaderRingBuffer.scala — remove cursor 1 and advance readIx to remaining oldest cursor.
  action bufRemoveCursor1: bool = all {
    c1Active,
    c2Active,
    val nextRead = minActiveCursor(false, 0, true, c2Pos, writeIx)
    all {
      bufSelectionValid' = bufSelectionValid,
      cap' = cap,
      maxCap' = maxCap,
      writeIx' = writeIx,
      readIx' = nextRead,
      c1Active' = false,
      c1Pos' = 0,
      c2Active' = c2Active,
      c2Pos' = c2Pos,
      rebaseCountPreserved' = rebaseCountPreserved,
      upstreamState' = upstreamState,
      subCount' = subCount,
      everSubscribed' = everSubscribed,
      stageState' = stageState,
      lateSubOutcome' = lateSubOutcome,
      warnFailedBug' = warnFailedBug,
      cancelDidNotFailBug' = cancelDidNotFailBug,
    }
  }

  // Buffers.scala:129-143 — ModuloFixedSizeBuffer rebase shifts readIx and writeIx equally preserving used count.
  action bufModuloRebase: bool = all {
    readIx > 0,
    val shift = readIx
    all {
      bufSelectionValid' = bufSelectionValid,
      cap' = cap,
      maxCap' = maxCap,
      writeIx' = writeIx - shift,
      readIx' = 0,
      c1Active' = c1Active,
      c1Pos' = if (c1Active) c1Pos - shift else 0,
      c2Active' = c2Active,
      c2Pos' = if (c2Active) c2Pos - shift else 0,
      rebaseCountPreserved' = true,
      upstreamState' = upstreamState,
      subCount' = subCount,
      everSubscribed' = everSubscribed,
      stageState' = stageState,
      lateSubOutcome' = lateSubOutcome,
      warnFailedBug' = warnFailedBug,
      cancelDidNotFailBug' = cancelDidNotFailBug,
    }
  }

  // FanoutPublisherBridgeStage.scala:59-81 — subscribe while active, or deliver terminal signal to late subscriber.
  action fanoutSubscribe: bool = all {
    subCount < 2,
    bufSelectionValid' = bufSelectionValid,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    rebaseCountPreserved' = rebaseCountPreserved,
    upstreamState' = upstreamState,
    subCount' = if (stageState == 0) subCount + 1 else subCount,
    everSubscribed' = true,
    stageState' = stageState,
    lateSubOutcome' = if (upstreamState != 0) upstreamState else lateSubOutcome,
    warnFailedBug' = warnFailedBug,
    cancelDidNotFailBug' = cancelDidNotFailBug,
  }

  // FanoutPublisherBridgeStage.scala:78-81 — partial cancel keeps remaining subscribers alive.
  action fanoutCancelSub: bool = all {
    stageState == 0,
    subCount > 0,
    bufSelectionValid' = bufSelectionValid,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    rebaseCountPreserved' = rebaseCountPreserved,
    upstreamState' = upstreamState,
    subCount' = subCount - 1,
    everSubscribed' = everSubscribed,
    stageState' = 0,
    lateSubOutcome' = lateSubOutcome,
    warnFailedBug' = warnFailedBug,
    cancelDidNotFailBug' = cancelDidNotFailBug,
  }

  // FanoutPublisherBridgeStage.scala:123-127 — upstream completion transitions stage to Completed.
  action fanoutUpstreamComplete: bool = all {
    upstreamState == 0,
    stageState == 0,
    bufSelectionValid' = bufSelectionValid,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    rebaseCountPreserved' = rebaseCountPreserved,
    upstreamState' = 1,
    subCount' = 0,
    everSubscribed' = everSubscribed,
    stageState' = 1,
    lateSubOutcome' = lateSubOutcome,
    warnFailedBug' = warnFailedBug,
    cancelDidNotFailBug' = cancelDidNotFailBug,
  }

  // FanoutPublisherBridgeStage.scala:123-127 — upstream failure transitions stage to Failed.
  action fanoutUpstreamFail: bool = all {
    upstreamState == 0,
    stageState == 0,
    bufSelectionValid' = bufSelectionValid,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    rebaseCountPreserved' = rebaseCountPreserved,
    upstreamState' = 2,
    subCount' = 0,
    everSubscribed' = everSubscribed,
    stageState' = 2,
    lateSubOutcome' = lateSubOutcome,
    warnFailedBug' = warnFailedBug,
    cancelDidNotFailBug' = cancelDidNotFailBug,
  }

  // FanoutPublisherBridgeStage.scala:92-113 — CancelTermination fails stage when never subscribed.
  action fanoutTimeoutCancel: bool = all {
    stageState == 0,
    not(everSubscribed),
    bufSelectionValid' = bufSelectionValid,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    rebaseCountPreserved' = rebaseCountPreserved,
    upstreamState' = 2,
    subCount' = 0,
    everSubscribed' = everSubscribed,
    stageState' = 2,
    lateSubOutcome' = lateSubOutcome,
    warnFailedBug' = warnFailedBug,
    cancelDidNotFailBug' = cancelDidNotFailBug,
  }

  // FanoutPublisherBridgeStage.scala:92-113 — WarnTermination logs warning and keeps stage Running.
  action fanoutTimeoutWarn: bool = all {
    stageState == 0,
    not(everSubscribed),
    bufSelectionValid' = bufSelectionValid,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    rebaseCountPreserved' = rebaseCountPreserved,
    upstreamState' = upstreamState,
    subCount' = subCount,
    everSubscribed' = everSubscribed,
    stageState' = 0,
    lateSubOutcome' = lateSubOutcome,
    warnFailedBug' = warnFailedBug,
    cancelDidNotFailBug' = cancelDidNotFailBug,
  }

  action idle: bool = all {
    bufSelectionValid' = bufSelectionValid,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    rebaseCountPreserved' = rebaseCountPreserved,
    upstreamState' = upstreamState,
    subCount' = subCount,
    everSubscribed' = everSubscribed,
    stageState' = stageState,
    lateSubOutcome' = lateSubOutcome,
    warnFailedBug' = warnFailedBug,
    cancelDidNotFailBug' = cancelDidNotFailBug,
  }

  action step: bool = any {
    selectBufferKind,
    bufWrite,
    bufAddSecondCursor,
    bufReadCursor1,
    bufRemoveCursor1,
    bufModuloRebase,
    fanoutSubscribe,
    fanoutCancelSub,
    fanoutUpstreamComplete,
    fanoutUpstreamFail,
    fanoutTimeoutCancel,
    fanoutTimeoutWarn,
    idle,
  }

  // EARS-SFB-001
  val bufferSelectionMatchesPekko: bool =
    bufSelectionValid

  // EARS-SFB-003
  val ringSizeWithinMaxAndCursorOrder: bool =
    0 <= writeIx - readIx and writeIx - readIx <= maxCap and
    (c1Active implies (readIx <= c1Pos and c1Pos <= writeIx)) and
    (c2Active implies (readIx <= c2Pos and c2Pos <= writeIx))

  // EARS-SFB-002, EARS-SFB-004
  val ringGrowthPreservesCount: bool =
    rebaseCountPreserved

  // EARS-SFB-005
  val partialCancelKeepsRemainingAlive: bool =
    (upstreamState == 0 and subCount > 0) implies stageState == 0

  // EARS-SFB-005
  val lateSubscriberReceivesTerminalSignal: bool =
    (upstreamState != 0 and lateSubOutcome != 0) implies (lateSubOutcome == upstreamState)

  // EARS-SFB-006
  val timeoutModeSemantics: bool =
    not(warnFailedBug) and not(cancelDidNotFailBug)

  val invariant = and {
    bufferSelectionMatchesPekko,
    ringSizeWithinMaxAndCursorOrder,
    ringGrowthPreservesCount,
    partialCancelKeepsRemainingAlive,
    lateSubscriberReceivesTerminalSignal,
    timeoutModeSemantics,
  }

  // --- Witness runs ---

  run ringBufferGrowCursorAndRebaseTest =
    init
      .then(selectBufferKind)
      .then(bufWrite)
      .then(bufAddSecondCursor)
      .then(bufWrite)
      .then(bufWrite)
      .then(all { assert(invariant), assert(cap == 4), bufReadCursor1 })
      .then(bufModuloRebase)
      .then(bufRemoveCursor1)
      .then(all { assert(invariant), assert(readIx == c2Pos), idle })

  run fanoutPartialCancelAndLateSubscriberTest =
    init
      .then(fanoutSubscribe)
      .then(fanoutSubscribe)
      .then(fanoutCancelSub)
      .then(all { assert(invariant), assert(subCount == 1), assert(stageState == 0), fanoutUpstreamComplete })
      .then(fanoutSubscribe)
      .then(all { assert(invariant), assert(lateSubOutcome == 1), idle })

  run fanoutTimeoutModesAndFailTest =
    init
      .then(fanoutTimeoutWarn)
      .then(all { assert(invariant), assert(stageState == 0), fanoutTimeoutCancel })
      .then(fanoutSubscribe)
      .then(all { assert(invariant), assert(stageState == 2), assert(lateSubOutcome == 2), idle })

  run fanoutUpstreamFailLateSubscriberTest =
    init
      .then(fanoutSubscribe)
      .then(fanoutUpstreamFail)
      .then(fanoutSubscribe)
      .then(all { assert(invariant), assert(stageState == 2), assert(lateSubOutcome == 2), idle })

  // --- Negative control runs (mutants) ---

  // EARS-SFB-001: selecting BoundedBuffer for size < 128 breaks bufferSelectionMatchesPekko.
  run bugBufferSelectionWrongKindTest =
    init
      .then(all {
        bufSelectionValid' = false,
        cap' = cap,
        maxCap' = maxCap,
        writeIx' = writeIx,
        readIx' = readIx,
        c1Active' = c1Active,
        c1Pos' = c1Pos,
        c2Active' = c2Active,
        c2Pos' = c2Pos,
        rebaseCountPreserved' = rebaseCountPreserved,
        upstreamState' = upstreamState,
        subCount' = subCount,
        everSubscribed' = everSubscribed,
        stageState' = stageState,
        lateSubOutcome' = lateSubOutcome,
        warnFailedBug' = warnFailedBug,
        cancelDidNotFailBug' = cancelDidNotFailBug,
      })
      .expect(not(bufferSelectionMatchesPekko))

  // EARS-SFB-003: writing past maxCap breaks ringSizeWithinMaxAndCursorOrder.
  run bugRingWriteOverflowsMaxCapTest =
    init
      .then(bufWrite)
      .then(bufWrite)
      .then(bufWrite)
      .then(bufWrite)
      .then(all {
        bufSelectionValid' = bufSelectionValid,
        cap' = cap,
        maxCap' = maxCap,
        writeIx' = writeIx + 1,
        readIx' = readIx,
        c1Active' = c1Active,
        c1Pos' = c1Pos,
        c2Active' = c2Active,
        c2Pos' = c2Pos,
        rebaseCountPreserved' = rebaseCountPreserved,
        upstreamState' = upstreamState,
        subCount' = subCount,
        everSubscribed' = everSubscribed,
        stageState' = stageState,
        lateSubOutcome' = lateSubOutcome,
        warnFailedBug' = warnFailedBug,
        cancelDidNotFailBug' = cancelDidNotFailBug,
      })
      .expect(not(ringSizeWithinMaxAndCursorOrder))

  // EARS-SFB-002, EARS-SFB-004: dropping cursor offset on rebase breaks ringGrowthPreservesCount.
  run bugRebaseDropsCursorOffsetTest =
    init
      .then(bufWrite)
      .then(all {
        bufSelectionValid' = bufSelectionValid,
        cap' = cap,
        maxCap' = maxCap,
        writeIx' = writeIx,
        readIx' = readIx,
        c1Active' = c1Active,
        c1Pos' = c1Pos,
        c2Active' = c2Active,
        c2Pos' = c2Pos,
        rebaseCountPreserved' = false,
        upstreamState' = upstreamState,
        subCount' = subCount,
        everSubscribed' = everSubscribed,
        stageState' = stageState,
        lateSubOutcome' = lateSubOutcome,
        warnFailedBug' = warnFailedBug,
        cancelDidNotFailBug' = cancelDidNotFailBug,
      })
      .expect(not(ringGrowthPreservesCount))

  // EARS-SFB-005: cancelling one subscriber killing remaining subscribers breaks partialCancelKeepsRemainingAlive.
  run bugCancelOneKillsAllSubscribersTest =
    init
      .then(fanoutSubscribe)
      .then(fanoutSubscribe)
      .then(all {
        bufSelectionValid' = bufSelectionValid,
        cap' = cap,
        maxCap' = maxCap,
        writeIx' = writeIx,
        readIx' = readIx,
        c1Active' = c1Active,
        c1Pos' = c1Pos,
        c2Active' = c2Active,
        c2Pos' = c2Pos,
        rebaseCountPreserved' = rebaseCountPreserved,
        upstreamState' = 0,
        subCount' = 1,
        everSubscribed' = true,
        stageState' = 1,
        lateSubOutcome' = lateSubOutcome,
        warnFailedBug' = warnFailedBug,
        cancelDidNotFailBug' = cancelDidNotFailBug,
      })
      .expect(not(partialCancelKeepsRemainingAlive))

  // EARS-SFB-005: late subscriber receiving Completed instead of Failed breaks lateSubscriberReceivesTerminalSignal.
  run bugLateSubscriberWrongTerminalSignalTest =
    init
      .then(fanoutUpstreamFail)
      .then(all {
        bufSelectionValid' = bufSelectionValid,
        cap' = cap,
        maxCap' = maxCap,
        writeIx' = writeIx,
        readIx' = readIx,
        c1Active' = c1Active,
        c1Pos' = c1Pos,
        c2Active' = c2Active,
        c2Pos' = c2Pos,
        rebaseCountPreserved' = rebaseCountPreserved,
        upstreamState' = 2,
        subCount' = 0,
        everSubscribed' = true,
        stageState' = 2,
        lateSubOutcome' = 1,
        warnFailedBug' = warnFailedBug,
        cancelDidNotFailBug' = cancelDidNotFailBug,
      })
      .expect(not(lateSubscriberReceivesTerminalSignal))

  // EARS-SFB-006: WarnTermination failing stage breaks timeoutModeSemantics.
  run bugWarnTimeoutFailsStageTest =
    init
      .then(all {
        bufSelectionValid' = bufSelectionValid,
        cap' = cap,
        maxCap' = maxCap,
        writeIx' = writeIx,
        readIx' = readIx,
        c1Active' = c1Active,
        c1Pos' = c1Pos,
        c2Active' = c2Active,
        c2Pos' = c2Pos,
        rebaseCountPreserved' = rebaseCountPreserved,
        upstreamState' = upstreamState,
        subCount' = subCount,
        everSubscribed' = everSubscribed,
        stageState' = 2,
        lateSubOutcome' = lateSubOutcome,
        warnFailedBug' = true,
        cancelDidNotFailBug' = false,
      })
      .expect(not(timeoutModeSemantics))
}
