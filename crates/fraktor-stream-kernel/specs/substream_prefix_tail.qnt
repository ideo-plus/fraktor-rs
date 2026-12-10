// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of PrefixAndTail and FlatMapPrefix:
// prefix countdown (n < 0 clamp vs require n >= 0), tail substream handoff & keepGoing,
// NestedMaterializationCancellationPolicy (defer early downstream cancel vs NeverMaterializedException),
// abrupt termination failing matPromise, subscription timeout,
// and Rust 3-perspective abnormal transitions (in-flight/deferred, unexecuted Drop, re-entry)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:269-380
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala:28-235
module substream_prefix_tail {
  pure val PREFIX_N = 2

  // Pure domain decisions:
  // StreamOfStreams.scala:282 — PrefixAndTail clamps negative n to 0
  pure def clampPrefixAndTailCount(n: int): int =
    if (n < 0) 0 else n

  // FlatMapPrefix.scala:31 — FlatMapPrefix requires n >= 0
  pure def isValidFlatMapPrefixCount(n: int): bool = n >= 0

  // FlatMapPrefix.scala:117-128 — early downstream cancel policy:
  // returns 1 = DeferUntilMaterialized, 2 = FailNeverMaterializedAndCancel
  pure def earlyCancelDecision(propagateToNested: bool): int =
    if (propagateToNested) 1 else 2

  // Mode: 0 = PrefixAndTail, 1 = FlatMapPrefix (propagate=true), 2 = FlatMapPrefix (propagate=false)
  var opMode: int
  var prefixLeft: int
  var prefixComplete: bool
  var tailOpen: bool
  var tailSubscribed: bool
  var keepGoing: bool
  var timerActive: bool

  // Perspective 1: deferred early downstream cancellation held until materializeFlow()
  var deferredDownstreamCancel: bool
  // FlatMapPrefix materialized value promise: 0 = Pending, 1 = Completed, 2 = NeverMaterialized, 3 = AbruptTermination
  var matPromiseState: int

  var upstreamClosed: bool
  var stageCompleted: bool
  var stageFailed: bool

  // Negative-control violation flags
  var droppedDeferredCancel: bool
  var matPromiseLeftPendingOnStop: bool
  var reentrantDoubleMaterialize: bool
  var timeoutIgnoredInCancelMode: bool

  action init: bool = all {
    opMode' = 0,
    prefixLeft' = PREFIX_N,
    prefixComplete' = false,
    tailOpen' = false,
    tailSubscribed' = false,
    keepGoing' = false,
    timerActive' = false,
    deferredDownstreamCancel' = false,
    matPromiseState' = 0,
    upstreamClosed' = false,
    stageCompleted' = false,
    stageFailed' = false,
    droppedDeferredCancel' = false,
    matPromiseLeftPendingOnStop' = false,
    reentrantDoubleMaterialize' = false,
    timeoutIgnoredInCancelMode' = false,
  }

  // Select FlatMapPrefix with propagateToNestedMaterialization = true
  action selectFlatMapPrefixPropagate: bool = all {
    opMode == 0,
    prefixLeft == PREFIX_N,
    not(prefixComplete),
    not(stageCompleted),
    not(stageFailed),
    opMode' = 1,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    tailOpen' = tailOpen,
    tailSubscribed' = tailSubscribed,
    keepGoing' = keepGoing,
    timerActive' = timerActive,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedDeferredCancel' = droppedDeferredCancel,
    matPromiseLeftPendingOnStop' = matPromiseLeftPendingOnStop,
    reentrantDoubleMaterialize' = reentrantDoubleMaterialize,
    timeoutIgnoredInCancelMode' = timeoutIgnoredInCancelMode,
  }

  // Select FlatMapPrefix with propagateToNestedMaterialization = false
  action selectFlatMapPrefixNoPropagate: bool = all {
    opMode == 0,
    prefixLeft == PREFIX_N,
    not(prefixComplete),
    not(stageCompleted),
    not(stageFailed),
    opMode' = 2,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    tailOpen' = tailOpen,
    tailSubscribed' = tailSubscribed,
    keepGoing' = keepGoing,
    timerActive' = timerActive,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedDeferredCancel' = droppedDeferredCancel,
    matPromiseLeftPendingOnStop' = matPromiseLeftPendingOnStop,
    reentrantDoubleMaterialize' = reentrantDoubleMaterialize,
    timeoutIgnoredInCancelMode' = timeoutIgnoredInCancelMode,
  }

  // StreamOfStreams.scala:330-341 & FlatMapPrefix.scala:65-78 — accumulate prefix element;
  // when prefixLeft reaches 0, open tail / materializeFlow() and apply any deferredDownstreamCancel
  action pushPrefixElement: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    not(prefixComplete),
    prefixLeft > 0,
    val nextLeft = prefixLeft - 1
    val reachedZero = (nextLeft == 0)
    val isFlatMap = (opMode == 1 or opMode == 2)
    val applyDeferred = reachedZero and isFlatMap and deferredDownstreamCancel
    all {
      opMode' = opMode,
      prefixLeft' = nextLeft,
      prefixComplete' = reachedZero,
      tailOpen' = (reachedZero and not(applyDeferred)),
      tailSubscribed' = (reachedZero and isFlatMap and not(applyDeferred)),
      keepGoing' = (reachedZero and opMode == 0),
      timerActive' = (reachedZero and opMode == 0),
      deferredDownstreamCancel' = if (applyDeferred) false else deferredDownstreamCancel,
      matPromiseState' = if (reachedZero and isFlatMap) 1 else matPromiseState,
      upstreamClosed' = if (applyDeferred) true else upstreamClosed,
      stageCompleted' = applyDeferred,
      stageFailed' = stageFailed,
      droppedDeferredCancel' = droppedDeferredCancel,
      matPromiseLeftPendingOnStop' = matPromiseLeftPendingOnStop,
      reentrantDoubleMaterialize' = reentrantDoubleMaterialize,
      timeoutIgnoredInCancelMode' = timeoutIgnoredInCancelMode,
    }
  }

  // StreamOfStreams.scala:311-318 — tail subscriber pulls: clears keepGoing & cancels SubscriptionTimer
  action tailSubscribeAndPull: bool = all {
    opMode == 0,
    not(stageCompleted),
    not(stageFailed),
    prefixComplete,
    tailOpen,
    not(tailSubscribed),
    opMode' = opMode,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    tailOpen' = tailOpen,
    tailSubscribed' = true,
    keepGoing' = false,
    timerActive' = false,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedDeferredCancel' = droppedDeferredCancel,
    matPromiseLeftPendingOnStop' = matPromiseLeftPendingOnStop,
    reentrantDoubleMaterialize' = reentrantDoubleMaterialize,
    timeoutIgnoredInCancelMode' = timeoutIgnoredInCancelMode,
  }

  // StreamOfStreams.scala:290-307 — PrefixAndTail subscription timeout (CancelTermination closes tail & stage)
  action tailSubscriptionTimeoutCancel: bool = all {
    opMode == 0,
    not(stageCompleted),
    not(stageFailed),
    timerActive,
    not(tailSubscribed),
    opMode' = opMode,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    tailOpen' = false,
    tailSubscribed' = false,
    keepGoing' = false,
    timerActive' = false,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = true,
    stageCompleted' = true,
    stageFailed' = stageFailed,
    droppedDeferredCancel' = droppedDeferredCancel,
    matPromiseLeftPendingOnStop' = matPromiseLeftPendingOnStop,
    reentrantDoubleMaterialize' = reentrantDoubleMaterialize,
    timeoutIgnoredInCancelMode' = timeoutIgnoredInCancelMode,
  }

  // Perspective 1: FlatMapPrefix.scala:113-129 & StreamOfStreams.scala:368-371 — early downstream cancel
  action earlyDownstreamCancel: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(prefixComplete),
    not(deferredDownstreamCancel),
    val deferCancel = (opMode == 1 and earlyCancelDecision(true) == 1)
    all {
      opMode' = opMode,
      prefixLeft' = prefixLeft,
      prefixComplete' = prefixComplete,
      tailOpen' = tailOpen,
      tailSubscribed' = tailSubscribed,
      keepGoing' = keepGoing,
      timerActive' = timerActive,
      deferredDownstreamCancel' = deferCancel,
      matPromiseState' = if (opMode == 2) 2 else matPromiseState,
      upstreamClosed' = not(deferCancel),
      stageCompleted' = not(deferCancel),
      stageFailed' = stageFailed,
      droppedDeferredCancel' = droppedDeferredCancel,
      matPromiseLeftPendingOnStop' = matPromiseLeftPendingOnStop,
      reentrantDoubleMaterialize' = reentrantDoubleMaterialize,
      timeoutIgnoredInCancelMode' = timeoutIgnoredInCancelMode,
    }
  }

  // StreamOfStreams.scala:349-359 & FlatMapPrefix.scala:80-85 — upstream finishes (short input or after tail open)
  action onUpstreamFinish: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    val isFlatMap = (opMode == 1 or opMode == 2)
    val materializeOnFinish = isFlatMap and not(prefixComplete)
    all {
      opMode' = opMode,
      prefixLeft' = prefixLeft,
      prefixComplete' = true,
      tailOpen' = false,
      tailSubscribed' = tailSubscribed,
      keepGoing' = false,
      timerActive' = false,
      deferredDownstreamCancel' = false,
      matPromiseState' = if (materializeOnFinish) 1 else matPromiseState,
      upstreamClosed' = true,
      stageCompleted' = true,
      stageFailed' = stageFailed,
      droppedDeferredCancel' = droppedDeferredCancel,
      matPromiseLeftPendingOnStop' = matPromiseLeftPendingOnStop,
      reentrantDoubleMaterialize' = reentrantDoubleMaterialize,
      timeoutIgnoredInCancelMode' = timeoutIgnoredInCancelMode,
    }
  }

  // Perspective 2: FlatMapPrefix.scala:57-63 & StreamOfStreams.scala:361-366 —
  // abrupt termination / upstream failure before materialization completes matPromise with failure
  action abruptTerminateOrFail: bool = all {
    not(stageCompleted),
    not(stageFailed),
    val isFlatMap = (opMode == 1 or opMode == 2)
    all {
      opMode' = opMode,
      prefixLeft' = prefixLeft,
      prefixComplete' = prefixComplete,
      tailOpen' = false,
      tailSubscribed' = tailSubscribed,
      keepGoing' = false,
      timerActive' = false,
      deferredDownstreamCancel' = false,
      matPromiseState' = if (isFlatMap and matPromiseState == 0) 3 else matPromiseState,
      upstreamClosed' = true,
      stageCompleted' = false,
      stageFailed' = true,
      droppedDeferredCancel' = droppedDeferredCancel,
      matPromiseLeftPendingOnStop' = matPromiseLeftPendingOnStop,
      reentrantDoubleMaterialize' = reentrantDoubleMaterialize,
      timeoutIgnoredInCancelMode' = timeoutIgnoredInCancelMode,
    }
  }

  action idle: bool = all {
    opMode' = opMode,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    tailOpen' = tailOpen,
    tailSubscribed' = tailSubscribed,
    keepGoing' = keepGoing,
    timerActive' = timerActive,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedDeferredCancel' = droppedDeferredCancel,
    matPromiseLeftPendingOnStop' = matPromiseLeftPendingOnStop,
    reentrantDoubleMaterialize' = reentrantDoubleMaterialize,
    timeoutIgnoredInCancelMode' = timeoutIgnoredInCancelMode,
  }

  action step: bool = any {
    selectFlatMapPrefixPropagate,
    selectFlatMapPrefixNoPropagate,
    pushPrefixElement,
    tailSubscribeAndPull,
    tailSubscriptionTimeoutCancel,
    earlyDownstreamCancel,
    onUpstreamFinish,
    abruptTerminateOrFail,
    idle,
  }

  // --- Invariants ---
  val prefixLeftNonNegative = prefixLeft >= 0 and prefixLeft <= PREFIX_N

  val deferredCancelAppliedOnMaterialize =
    not(droppedDeferredCancel) and
    (prefixComplete implies not(deferredDownstreamCancel))

  val matPromiseResolvedOnFlatMapStop =
    not(matPromiseLeftPendingOnStop) and
    (((opMode == 1 or opMode == 2) and (stageCompleted or stageFailed)) implies (matPromiseState != 0))

  val subscriptionTimeoutClosesTail =
    not(timeoutIgnoredInCancelMode) and
    ((stageCompleted or stageFailed) implies (not(timerActive) and not(tailOpen)))

  val noReentrantDoubleMaterialize =
    not(reentrantDoubleMaterialize)

  val invariant = and {
    prefixLeftNonNegative,
    deferredCancelAppliedOnMaterialize,
    matPromiseResolvedOnFlatMapStop,
    subscriptionTimeoutClosesTail,
    noReentrantDoubleMaterialize,
  }

  // --- Negative-control bug actions ---
  // Bug 1 (Perspective 1): materializeFlow() forgets to apply deferredDownstreamCancel
  action bugDropDeferredCancelOnMaterialize: bool = all {
    opMode == 1,
    deferredDownstreamCancel,
    prefixLeft == 1,
    opMode' = opMode,
    prefixLeft' = 0,
    prefixComplete' = true,
    tailOpen' = true,
    tailSubscribed' = true,
    keepGoing' = keepGoing,
    timerActive' = timerActive,
    deferredDownstreamCancel' = true,
    matPromiseState' = 1,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = false,
    stageFailed' = stageFailed,
    droppedDeferredCancel' = true,
    matPromiseLeftPendingOnStop' = matPromiseLeftPendingOnStop,
    reentrantDoubleMaterialize' = reentrantDoubleMaterialize,
    timeoutIgnoredInCancelMode' = timeoutIgnoredInCancelMode,
  }

  // Bug 2 (Perspective 2 - Drop leak): abrupt stop leaves FlatMapPrefix matPromise pending
  action bugStopLeavesMatPromisePending: bool = all {
    (opMode == 1 or opMode == 2),
    matPromiseState == 0,
    not(stageFailed),
    opMode' = opMode,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    tailOpen' = false,
    tailSubscribed' = tailSubscribed,
    keepGoing' = false,
    timerActive' = false,
    deferredDownstreamCancel' = false,
    matPromiseState' = 0,
    upstreamClosed' = true,
    stageCompleted' = false,
    stageFailed' = true,
    droppedDeferredCancel' = droppedDeferredCancel,
    matPromiseLeftPendingOnStop' = true,
    reentrantDoubleMaterialize' = reentrantDoubleMaterialize,
    timeoutIgnoredInCancelMode' = timeoutIgnoredInCancelMode,
  }

  // Bug 3 (Perspective 3 - Re-entry): re-entrant callback triggers second materializeFlow()
  action bugReentrantDoubleMaterialize: bool = all {
    prefixComplete,
    opMode' = opMode,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    tailOpen' = tailOpen,
    tailSubscribed' = tailSubscribed,
    keepGoing' = keepGoing,
    timerActive' = timerActive,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedDeferredCancel' = droppedDeferredCancel,
    matPromiseLeftPendingOnStop' = matPromiseLeftPendingOnStop,
    reentrantDoubleMaterialize' = true,
    timeoutIgnoredInCancelMode' = timeoutIgnoredInCancelMode,
  }

  // Bug 4: subscription timeout fails to close tail in CancelTermination mode
  action bugTimeoutLeavesTailOpen: bool = all {
    opMode == 0,
    timerActive,
    not(tailSubscribed),
    opMode' = opMode,
    prefixLeft' = prefixLeft,
    prefixComplete' = prefixComplete,
    tailOpen' = true,
    tailSubscribed' = false,
    keepGoing' = false,
    timerActive' = false,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = true,
    stageCompleted' = true,
    stageFailed' = stageFailed,
    droppedDeferredCancel' = droppedDeferredCancel,
    matPromiseLeftPendingOnStop' = matPromiseLeftPendingOnStop,
    reentrantDoubleMaterialize' = reentrantDoubleMaterialize,
    timeoutIgnoredInCancelMode' = true,
  }

  // Bug 5: prefixLeft decrements below 0 (underflow)
  action bugPrefixLeftUnderflow: bool = all {
    prefixLeft == 0,
    opMode' = opMode,
    prefixLeft' = -1,
    prefixComplete' = prefixComplete,
    tailOpen' = tailOpen,
    tailSubscribed' = tailSubscribed,
    keepGoing' = keepGoing,
    timerActive' = timerActive,
    deferredDownstreamCancel' = deferredDownstreamCancel,
    matPromiseState' = matPromiseState,
    upstreamClosed' = upstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    droppedDeferredCancel' = droppedDeferredCancel,
    matPromiseLeftPendingOnStop' = matPromiseLeftPendingOnStop,
    reentrantDoubleMaterialize' = reentrantDoubleMaterialize,
    timeoutIgnoredInCancelMode' = timeoutIgnoredInCancelMode,
  }

  action mutantStep: bool = any { step, bugStopLeavesMatPromisePending }

  // --- Positive witness runs ---
  run prefixAndTailSubscribeAndCompleteTest =
    init
      .then(pushPrefixElement)
      .then(pushPrefixElement)
      .then(tailSubscribeAndPull)
      .then(onUpstreamFinish)
      .expect(and {
        invariant,
        clampPrefixAndTailCount(-5) == 0,
        clampPrefixAndTailCount(2) == 2,
        isValidFlatMapPrefixCount(0),
        not(isValidFlatMapPrefixCount(-1)),
        stageCompleted,
        tailSubscribed,
        not(timerActive),
      })

  run prefixAndTailSubscriptionTimeoutTest =
    init
      .then(pushPrefixElement)
      .then(pushPrefixElement)
      .then(tailSubscriptionTimeoutCancel)
      .expect(and {
        invariant,
        stageCompleted,
        not(tailOpen),
        not(timerActive),
      })

  run flatMapPrefixDeferredCancelTest =
    init
      .then(selectFlatMapPrefixPropagate)
      .then(pushPrefixElement)
      .then(earlyDownstreamCancel)
      .then(pushPrefixElement)
      .expect(and {
        invariant,
        earlyCancelDecision(true) == 1,
        earlyCancelDecision(false) == 2,
        matPromiseState == 1,
        stageCompleted,
        not(deferredDownstreamCancel),
      })

  run flatMapPrefixNoPropagateAndAbruptTest =
    init
      .then(selectFlatMapPrefixNoPropagate)
      .then(earlyDownstreamCancel)
      .expect(and {
        invariant,
        matPromiseState == 2,
        stageCompleted,
      })

  run flatMapPrefixAbruptTerminationTest =
    init
      .then(selectFlatMapPrefixPropagate)
      .then(abruptTerminateOrFail)
      .expect(and {
        invariant,
        matPromiseState == 3,
        stageFailed,
      })

  // --- Negative-control runs ---
  run bugDropDeferredCancelOnMaterializeTest =
    init
      .then(selectFlatMapPrefixPropagate)
      .then(pushPrefixElement)
      .then(earlyDownstreamCancel)
      .then(bugDropDeferredCancelOnMaterialize)
      .expect(not(deferredCancelAppliedOnMaterialize) and not(invariant))

  run bugStopLeavesMatPromisePendingTest =
    init
      .then(selectFlatMapPrefixPropagate)
      .then(bugStopLeavesMatPromisePending)
      .expect(not(matPromiseResolvedOnFlatMapStop) and not(invariant))

  run bugReentrantDoubleMaterializeTest =
    init
      .then(pushPrefixElement)
      .then(pushPrefixElement)
      .then(bugReentrantDoubleMaterialize)
      .expect(not(noReentrantDoubleMaterialize) and not(invariant))

  run bugTimeoutLeavesTailOpenTest =
    init
      .then(pushPrefixElement)
      .then(pushPrefixElement)
      .then(bugTimeoutLeavesTailOpen)
      .expect(not(subscriptionTimeoutClosesTail) and not(invariant))

  run bugPrefixLeftUnderflowTest =
    init
      .then(pushPrefixElement)
      .then(pushPrefixElement)
      .then(bugPrefixLeftUnderflow)
      .expect(not(prefixLeftNonNegative) and not(invariant))
}
