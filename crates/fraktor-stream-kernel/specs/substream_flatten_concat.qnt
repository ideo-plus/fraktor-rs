// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of FlattenMerge (flatMapMerge / flatMapConcat),
// FlattenConcat (flatMapConcat with parallelism), concatAllLazy, and mergeAll:
// breadth/parallelism capacity, FIFO head ordering in FlattenConcat, Success(null) empty
// FutureSource fast path, pull suppression & resume, postStop resource cleanup,
// and Rust 3-perspective abnormal transitions (in-flight, unexecuted Drop, re-entry)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:49-265
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlattenConcat.scala:39-150
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:2802-2863, 3521-3532, 3718-3735
module substream_flatten_concat {
  pure val CAPACITY = 2

  // Pure domain decisions (FlattenMerge / FlattenConcat):
  // StreamOfStreams.scala:51, 63, 110, 234-245 & FlattenConcat.scala:41, 75, 80
  pure def isValidBreadth(b: int): bool = b >= 1

  pure def totalActiveSources(subSinks: int, pendingSingle: int, pendingInflight: int): int =
    subSinks + pendingSingle + pendingInflight

  pure def shouldResumePullAfterRemove(activeBeforeRemove: int, cap: int): bool =
    activeBeforeRemove == cap

  pure def shouldCompleteOnDrain(upstreamClosed: bool, activeAfterRemove: int): bool =
    upstreamClosed and (activeAfterRemove == 0)

  // Mode: 0 = FlattenMerge (breadth=CAPACITY), 1 = FlattenConcat (parallelism=CAPACITY, FIFO head order)
  var concatOrderMode: int
  var activeSubSinks: int
  // Perspective 1: in-flight pending FutureSource / value-presented source occupying a slot
  var pendingInflight: int
  var headSlotPendingFuture: bool
  var queuedReadyCount: int
  var upstreamPulled: bool
  var upstreamClosed: bool
  var downstreamAvailable: bool
  var stageCompleted: bool
  var stageFailed: bool
  var emittedCount: int

  // Negative-control violation trackers
  var exceededCapacity: bool
  var outOfOrderEmitInConcat: bool
  var nullElementPushed: bool
  var leakedInflightOnStop: bool
  var reentrantDoublePush: bool

  action init: bool = all {
    concatOrderMode' = 0,
    activeSubSinks' = 0,
    pendingInflight' = 0,
    headSlotPendingFuture' = false,
    queuedReadyCount' = 0,
    upstreamPulled' = false,
    upstreamClosed' = false,
    downstreamAvailable' = false,
    stageCompleted' = false,
    stageFailed' = false,
    emittedCount' = 0,
    exceededCapacity' = false,
    outOfOrderEmitInConcat' = false,
    nullElementPushed' = false,
    leakedInflightOnStop' = false,
    reentrantDoublePush' = false,
  }

  // Select FlattenConcat ordered mode before processing
  action selectConcatOrderMode: bool = all {
    concatOrderMode == 0,
    totalActiveSources(activeSubSinks, 0, pendingInflight) == 0,
    not(stageCompleted),
    not(stageFailed),
    concatOrderMode' = 1,
    activeSubSinks' = activeSubSinks,
    pendingInflight' = pendingInflight,
    headSlotPendingFuture' = headSlotPendingFuture,
    queuedReadyCount' = queuedReadyCount,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = downstreamAvailable,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    emittedCount' = emittedCount,
    exceededCapacity' = exceededCapacity,
    outOfOrderEmitInConcat' = outOfOrderEmitInConcat,
    nullElementPushed' = nullElementPushed,
    leakedInflightOnStop' = leakedInflightOnStop,
    reentrantDoublePush' = reentrantDoublePush,
  }

  // Downstream requests an element
  action downstreamPull: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(downstreamAvailable),
    concatOrderMode' = concatOrderMode,
    activeSubSinks' = activeSubSinks,
    pendingInflight' = pendingInflight,
    headSlotPendingFuture' = headSlotPendingFuture,
    queuedReadyCount' = queuedReadyCount,
    upstreamPulled' = (upstreamPulled or (not(upstreamClosed) and totalActiveSources(activeSubSinks, 0, pendingInflight) < CAPACITY)),
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = true,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    emittedCount' = emittedCount,
    exceededCapacity' = exceededCapacity,
    outOfOrderEmitInConcat' = outOfOrderEmitInConcat,
    nullElementPushed' = nullElementPushed,
    leakedInflightOnStop' = leakedInflightOnStop,
    reentrantDoublePush' = reentrantDoublePush,
  }

  // StreamOfStreams.scala:107-111, 214-231 — attach SubSinkInlet within breadth/parallelism
  action attachSubSinkSource: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    totalActiveSources(activeSubSinks, 0, pendingInflight) < CAPACITY,
    val nextTotal = totalActiveSources(activeSubSinks + 1, 0, pendingInflight)
    all {
      concatOrderMode' = concatOrderMode,
      activeSubSinks' = activeSubSinks + 1,
      pendingInflight' = pendingInflight,
      headSlotPendingFuture' = headSlotPendingFuture,
      queuedReadyCount' = queuedReadyCount,
      upstreamPulled' = (nextTotal < CAPACITY),
      upstreamClosed' = upstreamClosed,
      downstreamAvailable' = downstreamAvailable,
      stageCompleted' = stageCompleted,
      stageFailed' = stageFailed,
      emittedCount' = emittedCount,
      exceededCapacity' = exceededCapacity,
      outOfOrderEmitInConcat' = outOfOrderEmitInConcat,
      nullElementPushed' = nullElementPushed,
      leakedInflightOnStop' = leakedInflightOnStop,
      reentrantDoublePush' = reentrantDoublePush,
    }
  }

  // Perspective 1: StreamOfStreams.scala:207-212 — add pending FutureSource occupying a slot
  action addPendingFutureSource: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    totalActiveSources(activeSubSinks, 0, pendingInflight) < CAPACITY,
    val wasEmpty = (totalActiveSources(activeSubSinks, 0, pendingInflight) == 0)
    val nextTotal = totalActiveSources(activeSubSinks, 0, pendingInflight + 1)
    all {
      concatOrderMode' = concatOrderMode,
      activeSubSinks' = activeSubSinks,
      pendingInflight' = pendingInflight + 1,
      headSlotPendingFuture' = (headSlotPendingFuture or wasEmpty),
      queuedReadyCount' = queuedReadyCount,
      upstreamPulled' = (nextTotal < CAPACITY),
      upstreamClosed' = upstreamClosed,
      downstreamAvailable' = downstreamAvailable,
      stageCompleted' = stageCompleted,
      stageFailed' = stageFailed,
      emittedCount' = emittedCount,
      exceededCapacity' = exceededCapacity,
      outOfOrderEmitInConcat' = outOfOrderEmitInConcat,
      nullElementPushed' = nullElementPushed,
      leakedInflightOnStop' = leakedInflightOnStop,
      reentrantDoublePush' = reentrantDoublePush,
    }
  }

  // StreamOfStreams.scala:188-196 & FlattenConcat.scala:57-68 — Success(null) completes slot without emitting null
  action inflightFutureSuccessNullCompletesSlot: bool = all {
    not(stageCompleted),
    not(stageFailed),
    pendingInflight > 0,
    val activeBefore = totalActiveSources(activeSubSinks, 0, pendingInflight)
    val nextPending = pendingInflight - 1
    val activeAfter = totalActiveSources(activeSubSinks, 0, nextPending)
    val resumePull = not(upstreamClosed) and shouldResumePullAfterRemove(activeBefore, CAPACITY)
    val done = shouldCompleteOnDrain(upstreamClosed, activeAfter)
    all {
      concatOrderMode' = concatOrderMode,
      activeSubSinks' = activeSubSinks,
      pendingInflight' = nextPending,
      headSlotPendingFuture' = false,
      queuedReadyCount' = queuedReadyCount,
      upstreamPulled' = (upstreamPulled or resumePull),
      upstreamClosed' = upstreamClosed,
      downstreamAvailable' = downstreamAvailable,
      stageCompleted' = done,
      stageFailed' = stageFailed,
      emittedCount' = emittedCount,
      exceededCapacity' = exceededCapacity,
      outOfOrderEmitInConcat' = outOfOrderEmitInConcat,
      nullElementPushed' = nullElementPushed,
      leakedInflightOnStop' = leakedInflightOnStop,
      reentrantDoublePush' = reentrantDoublePush,
    }
  }

  // StreamOfStreams.scala:74-86, 217-224 & FlattenConcat.scala:57-70 — emit element respecting concat FIFO order
  // Perspective 3: callback emits safely only when downstreamAvailable, clearing downstreamAvailable before any resume pull
  action emitFromActiveSource: bool = all {
    not(stageCompleted),
    not(stageFailed),
    downstreamAvailable,
    emittedCount < 3,
    (activeSubSinks > 0 or pendingInflight > 0),
    // In FlattenConcat mode, cannot emit from a non-head source while headSlotPendingFuture is still pending
    ((concatOrderMode == 0) or not(headSlotPendingFuture) or pendingInflight > 0),
    val consumeInflight = (pendingInflight > 0 and (headSlotPendingFuture or activeSubSinks == 0))
    val activeBefore = totalActiveSources(activeSubSinks, 0, pendingInflight)
    val nextSubSinks = if (consumeInflight) activeSubSinks else (activeSubSinks - 1)
    val nextPending = if (consumeInflight) (pendingInflight - 1) else pendingInflight
    val activeAfter = totalActiveSources(nextSubSinks, 0, nextPending)
    val resumePull = not(upstreamClosed) and shouldResumePullAfterRemove(activeBefore, CAPACITY)
    val done = shouldCompleteOnDrain(upstreamClosed, activeAfter)
    all {
      concatOrderMode' = concatOrderMode,
      activeSubSinks' = nextSubSinks,
      pendingInflight' = nextPending,
      headSlotPendingFuture' = if (consumeInflight) false else headSlotPendingFuture,
      queuedReadyCount' = queuedReadyCount,
      upstreamPulled' = (upstreamPulled or resumePull),
      upstreamClosed' = upstreamClosed,
      downstreamAvailable' = false,
      stageCompleted' = done,
      stageFailed' = stageFailed,
      emittedCount' = emittedCount + 1,
      exceededCapacity' = exceededCapacity,
      outOfOrderEmitInConcat' = outOfOrderEmitInConcat,
      nullElementPushed' = nullElementPushed,
      leakedInflightOnStop' = leakedInflightOnStop,
      reentrantDoublePush' = reentrantDoublePush,
    }
  }

  // StreamOfStreams.scala:113 & FlattenConcat.scala:80 — upstream finish completes only when activeSources == 0
  action onUpstreamFinish: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    val active = totalActiveSources(activeSubSinks, 0, pendingInflight)
    all {
      concatOrderMode' = concatOrderMode,
      activeSubSinks' = activeSubSinks,
      pendingInflight' = pendingInflight,
      headSlotPendingFuture' = headSlotPendingFuture,
      queuedReadyCount' = queuedReadyCount,
      upstreamPulled' = false,
      upstreamClosed' = true,
      downstreamAvailable' = downstreamAvailable,
      stageCompleted' = shouldCompleteOnDrain(true, active),
      stageFailed' = stageFailed,
      emittedCount' = emittedCount,
      exceededCapacity' = exceededCapacity,
      outOfOrderEmitInConcat' = outOfOrderEmitInConcat,
      nullElementPushed' = nullElementPushed,
      leakedInflightOnStop' = leakedInflightOnStop,
      reentrantDoublePush' = reentrantDoublePush,
    }
  }

  // Perspective 2: StreamOfStreams.scala:248-259 & FlattenConcat.scala:82-85 —
  // postStop / downstream cancel / failure cancels all SubSinkInlets & queued InflightSources
  action stopOrFailCancelsAllInflight: bool = all {
    not(stageCompleted),
    not(stageFailed),
    concatOrderMode' = concatOrderMode,
    activeSubSinks' = 0,
    pendingInflight' = 0,
    headSlotPendingFuture' = false,
    queuedReadyCount' = 0,
    upstreamPulled' = false,
    upstreamClosed' = true,
    downstreamAvailable' = false,
    stageCompleted' = false,
    stageFailed' = true,
    emittedCount' = emittedCount,
    exceededCapacity' = exceededCapacity,
    outOfOrderEmitInConcat' = outOfOrderEmitInConcat,
    nullElementPushed' = nullElementPushed,
    leakedInflightOnStop' = leakedInflightOnStop,
    reentrantDoublePush' = reentrantDoublePush,
  }

  action idle: bool = all {
    concatOrderMode' = concatOrderMode,
    activeSubSinks' = activeSubSinks,
    pendingInflight' = pendingInflight,
    headSlotPendingFuture' = headSlotPendingFuture,
    queuedReadyCount' = queuedReadyCount,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = downstreamAvailable,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    emittedCount' = emittedCount,
    exceededCapacity' = exceededCapacity,
    outOfOrderEmitInConcat' = outOfOrderEmitInConcat,
    nullElementPushed' = nullElementPushed,
    leakedInflightOnStop' = leakedInflightOnStop,
    reentrantDoublePush' = reentrantDoublePush,
  }

  action step: bool = any {
    selectConcatOrderMode,
    downstreamPull,
    attachSubSinkSource,
    addPendingFutureSource,
    inflightFutureSuccessNullCompletesSlot,
    emitFromActiveSource,
    onUpstreamFinish,
    stopOrFailCancelsAllInflight,
    idle,
  }

  // --- Invariants ---
  val activeSourcesWithinCapacity =
    not(exceededCapacity) and
    (totalActiveSources(activeSubSinks, 0, pendingInflight) <= CAPACITY)

  val concatPreservesHeadOrder =
    not(outOfOrderEmitInConcat)

  val noNullEmittedFromFutureSource =
    not(nullElementPushed)

  val stopDrainsAllInflightSources =
    not(leakedInflightOnStop) and
    ((stageCompleted or stageFailed) implies (totalActiveSources(activeSubSinks, 0, pendingInflight) == 0))

  val noReentrantDoublePush =
    not(reentrantDoublePush)

  val invariant = and {
    activeSourcesWithinCapacity,
    concatPreservesHeadOrder,
    noNullEmittedFromFutureSource,
    stopDrainsAllInflightSources,
    noReentrantDoublePush,
  }

  // --- Negative-control bug actions ---
  // Bug 1: attach source ignoring breadth/parallelism capacity
  action bugExceedCapacity: bool = all {
    totalActiveSources(activeSubSinks, 0, pendingInflight) == CAPACITY,
    concatOrderMode' = concatOrderMode,
    activeSubSinks' = activeSubSinks + 1,
    pendingInflight' = pendingInflight,
    headSlotPendingFuture' = headSlotPendingFuture,
    queuedReadyCount' = queuedReadyCount,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = downstreamAvailable,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    emittedCount' = emittedCount,
    exceededCapacity' = true,
    outOfOrderEmitInConcat' = outOfOrderEmitInConcat,
    nullElementPushed' = nullElementPushed,
    leakedInflightOnStop' = leakedInflightOnStop,
    reentrantDoublePush' = reentrantDoublePush,
  }

  // Bug 2 (Perspective 1): FlattenConcat emits from tail source while head FutureSource is still pending
  action bugConcatEmitsOutOfOrder: bool = all {
    concatOrderMode == 1,
    headSlotPendingFuture,
    activeSubSinks > 0,
    downstreamAvailable,
    concatOrderMode' = concatOrderMode,
    activeSubSinks' = activeSubSinks - 1,
    pendingInflight' = pendingInflight,
    headSlotPendingFuture' = headSlotPendingFuture,
    queuedReadyCount' = queuedReadyCount,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = false,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    emittedCount' = emittedCount + 1,
    exceededCapacity' = exceededCapacity,
    outOfOrderEmitInConcat' = true,
    nullElementPushed' = nullElementPushed,
    leakedInflightOnStop' = leakedInflightOnStop,
    reentrantDoublePush' = reentrantDoublePush,
  }

  // Bug 3: push null on FutureSource Success(null) instead of completing slot
  action bugPushNullOnFutureNull: bool = all {
    pendingInflight > 0,
    downstreamAvailable,
    concatOrderMode' = concatOrderMode,
    activeSubSinks' = activeSubSinks,
    pendingInflight' = pendingInflight - 1,
    headSlotPendingFuture' = false,
    queuedReadyCount' = queuedReadyCount,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = false,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    emittedCount' = emittedCount + 1,
    exceededCapacity' = exceededCapacity,
    outOfOrderEmitInConcat' = outOfOrderEmitInConcat,
    nullElementPushed' = true,
    leakedInflightOnStop' = leakedInflightOnStop,
    reentrantDoublePush' = reentrantDoublePush,
  }

  // Bug 4 (Perspective 2 - Drop leak): fail/stop stage leaving queued InflightSource uncancelled
  action bugStopLeaksInflight: bool = all {
    pendingInflight > 0,
    not(stageFailed),
    concatOrderMode' = concatOrderMode,
    activeSubSinks' = 0,
    pendingInflight' = pendingInflight,
    headSlotPendingFuture' = headSlotPendingFuture,
    queuedReadyCount' = queuedReadyCount,
    upstreamPulled' = false,
    upstreamClosed' = true,
    downstreamAvailable' = false,
    stageCompleted' = false,
    stageFailed' = true,
    emittedCount' = emittedCount,
    exceededCapacity' = exceededCapacity,
    outOfOrderEmitInConcat' = outOfOrderEmitInConcat,
    nullElementPushed' = nullElementPushed,
    leakedInflightOnStop' = true,
    reentrantDoublePush' = reentrantDoublePush,
  }

  // Bug 5 (Perspective 3 - Re-entry): callback pushes twice without checking downstreamAvailable
  action bugReentrantDoublePush: bool = all {
    not(downstreamAvailable),
    activeSubSinks > 0,
    concatOrderMode' = concatOrderMode,
    activeSubSinks' = activeSubSinks,
    pendingInflight' = pendingInflight,
    headSlotPendingFuture' = headSlotPendingFuture,
    queuedReadyCount' = queuedReadyCount,
    upstreamPulled' = upstreamPulled,
    upstreamClosed' = upstreamClosed,
    downstreamAvailable' = false,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    emittedCount' = emittedCount + 1,
    exceededCapacity' = exceededCapacity,
    outOfOrderEmitInConcat' = outOfOrderEmitInConcat,
    nullElementPushed' = nullElementPushed,
    leakedInflightOnStop' = leakedInflightOnStop,
    reentrantDoublePush' = true,
  }

  action mutantStep: bool = any { step, bugStopLeaksInflight }

  // --- Positive witness runs ---
  run flattenMergeBreadthAndDrainTest =
    init
      .then(downstreamPull)
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(onUpstreamFinish)
      .then(emitFromActiveSource)
      .then(downstreamPull)
      .then(emitFromActiveSource)
      .expect(and {
        invariant,
        isValidBreadth(2),
        not(isValidBreadth(0)),
        shouldResumePullAfterRemove(2, 2),
        shouldCompleteOnDrain(true, 0),
        stageCompleted,
        emittedCount == 2,
      })

  run flattenConcatNullFutureAndOrderTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(addPendingFutureSource)
      .then(attachSubSinkSource)
      .then(inflightFutureSuccessNullCompletesSlot)
      .then(emitFromActiveSource)
      .then(onUpstreamFinish)
      .expect(and {
        invariant,
        stageCompleted,
        emittedCount == 1,
        pendingInflight == 0,
      })

  run stopCancelsAllInflightTest =
    init
      .then(addPendingFutureSource)
      .then(attachSubSinkSource)
      .then(stopOrFailCancelsAllInflight)
      .expect(and {
        invariant,
        stageFailed,
        activeSubSinks == 0,
        pendingInflight == 0,
      })

  // --- Negative-control runs ---
  run bugExceedCapacityTest =
    init
      .then(attachSubSinkSource)
      .then(attachSubSinkSource)
      .then(bugExceedCapacity)
      .expect(not(activeSourcesWithinCapacity) and not(invariant))

  run bugConcatEmitsOutOfOrderTest =
    init
      .then(selectConcatOrderMode)
      .then(downstreamPull)
      .then(addPendingFutureSource)
      .then(attachSubSinkSource)
      .then(bugConcatEmitsOutOfOrder)
      .expect(not(concatPreservesHeadOrder) and not(invariant))

  run bugPushNullOnFutureNullTest =
    init
      .then(downstreamPull)
      .then(addPendingFutureSource)
      .then(bugPushNullOnFutureNull)
      .expect(not(noNullEmittedFromFutureSource) and not(invariant))

  run bugStopLeaksInflightTest =
    init
      .then(addPendingFutureSource)
      .then(bugStopLeaksInflight)
      .expect(not(stopDrainsAllInflightSources) and not(invariant))

  run bugReentrantDoublePushTest =
    init
      .then(attachSubSinkSource)
      .then(bugReentrantDoublePush)
      .expect(not(noReentrantDoublePush) and not(invariant))
}
