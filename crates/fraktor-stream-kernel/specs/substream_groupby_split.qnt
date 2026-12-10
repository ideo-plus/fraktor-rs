// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of GroupBy and Split (splitWhen / splitAfter):
// maxSubstreams accounting, allowClosedSubstreamRecreation, firstPushCounter / keepGoing,
// nextElement backpressure holding, supervision (Stop / Resume), eager substream cancel,
// subscription timeout, and Rust 3-perspective abnormal transitions
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:385-775
//   - stream/src/main/scala/org/apache/pekko/stream/TooManySubstreamsOpenException.scala:14-31
module substream_groupby_split {
  pure val MAX_SUBSTREAMS = 2

  // Pure domain decision: GroupBy budget validation & capacity check
  // StreamOfStreams.scala:391, 481-486
  pure def isValidMaxSubstreams(maxSub: int): bool = maxSub >= 1

  pure def canOpenSubstream(active: int, closed: int, maxSub: int): bool =
    (active + closed) < maxSub

  pure def nextClosedAfterSubstreamClose(closed: int, allowRecreation: bool): int =
    if (allowRecreation) closed else (closed + 1)

  // Mode: 0 = GroupBy, 1 = SplitWhen (SplitBefore), 2 = SplitAfter
  var opMode: int
  var allowRecreation: bool
  var eagerCancel: bool

  var activeSubstreams: int
  var closedSubstreams: int
  // Perspective 1: in-flight/deferred firstElement & backpressure nextElement
  var firstPushPending: int
  var hasNextElement: bool
  var keepGoing: bool

  var upstreamClosed: bool
  var downstreamClosed: bool
  var stageCompleted: bool
  var stageFailed: bool

  // Violation flags for negative controls
  var exceededMaxSubstreams: bool
  var completedWhileFirstPushPending: bool
  var reentrantDoublePull: bool
  var leakedSubstreamOnAbort: bool

  action init: bool = all {
    opMode' = 0,
    allowRecreation' = false,
    eagerCancel' = false,
    activeSubstreams' = 0,
    closedSubstreams' = 0,
    firstPushPending' = 0,
    hasNextElement' = false,
    keepGoing' = false,
    upstreamClosed' = false,
    downstreamClosed' = false,
    stageCompleted' = false,
    stageFailed' = false,
    exceededMaxSubstreams' = false,
    completedWhileFirstPushPending' = false,
    reentrantDoublePull' = false,
    leakedSubstreamOnAbort' = false,
  }

  // Configure mode (allowClosedSubstreamRecreation / SplitWhen / SplitAfter / eagerCancel)
  action configureSplitEagerCancel: bool = all {
    opMode == 0,
    activeSubstreams == 0,
    closedSubstreams == 0,
    not(stageCompleted),
    not(stageFailed),
    opMode' = 1,
    allowRecreation' = false,
    eagerCancel' = true,
    activeSubstreams' = activeSubstreams,
    closedSubstreams' = closedSubstreams,
    firstPushPending' = firstPushPending,
    hasNextElement' = hasNextElement,
    keepGoing' = keepGoing,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    exceededMaxSubstreams' = exceededMaxSubstreams,
    completedWhileFirstPushPending' = completedWhileFirstPushPending,
    reentrantDoublePull' = reentrantDoublePull,
    leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
  }

  action enableRecreationMode: bool = all {
    opMode == 0,
    activeSubstreams == 0,
    closedSubstreams == 0,
    not(allowRecreation),
    not(stageCompleted),
    not(stageFailed),
    opMode' = opMode,
    allowRecreation' = true,
    eagerCancel' = eagerCancel,
    activeSubstreams' = activeSubstreams,
    closedSubstreams' = closedSubstreams,
    firstPushPending' = firstPushPending,
    hasNextElement' = hasNextElement,
    keepGoing' = keepGoing,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    exceededMaxSubstreams' = exceededMaxSubstreams,
    completedWhileFirstPushPending' = completedWhileFirstPushPending,
    reentrantDoublePull' = reentrantDoublePull,
    leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
  }

  // StreamOfStreams.scala:484-509 — open new substream within maxSubstreams budget (sets keepGoing & firstPushPending)
  action openSubstream: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    not(downstreamClosed),
    canOpenSubstream(activeSubstreams, closedSubstreams, MAX_SUBSTREAMS),
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    activeSubstreams' = activeSubstreams + 1,
    closedSubstreams' = closedSubstreams,
    firstPushPending' = firstPushPending + 1,
    hasNextElement' = hasNextElement,
    keepGoing' = true,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    exceededMaxSubstreams' = exceededMaxSubstreams,
    completedWhileFirstPushPending' = completedWhileFirstPushPending,
    reentrantDoublePull' = reentrantDoublePull,
    leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
  }

  // StreamOfStreams.scala:484-493 — exceeding maxSubstreams fails under Stop decider
  action rejectOverMaxSubstreamsStop: bool = all {
    opMode == 0,
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    not(canOpenSubstream(activeSubstreams, closedSubstreams, MAX_SUBSTREAMS)),
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    activeSubstreams' = 0,
    closedSubstreams' = closedSubstreams,
    firstPushPending' = 0,
    hasNextElement' = false,
    keepGoing' = false,
    upstreamClosed' = true,
    downstreamClosed' = true,
    stageCompleted' = false,
    stageFailed' = true,
    exceededMaxSubstreams' = exceededMaxSubstreams,
    completedWhileFirstPushPending' = completedWhileFirstPushPending,
    reentrantDoublePull' = reentrantDoublePull,
    leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
  }

  // StreamOfStreams.scala:484-493 — exceeding maxSubstreams or keyFor/p throwing with Resume skips element
  action resumeSkipOnError: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    activeSubstreams' = activeSubstreams,
    closedSubstreams' = closedSubstreams,
    firstPushPending' = firstPushPending,
    hasNextElement' = hasNextElement,
    keepGoing' = keepGoing,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    exceededMaxSubstreams' = exceededMaxSubstreams,
    completedWhileFirstPushPending' = completedWhileFirstPushPending,
    reentrantDoublePull' = reentrantDoublePull,
    leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
  }

  // Perspective 1: substream backpressures -> parent holds nextElement
  action holdNextElementBackpressure: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    activeSubstreams > 0,
    not(hasNextElement),
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    activeSubstreams' = activeSubstreams,
    closedSubstreams' = closedSubstreams,
    firstPushPending' = firstPushPending,
    hasNextElement' = true,
    keepGoing' = keepGoing,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    exceededMaxSubstreams' = exceededMaxSubstreams,
    completedWhileFirstPushPending' = completedWhileFirstPushPending,
    reentrantDoublePull' = reentrantDoublePull,
    leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
  }

  // StreamOfStreams.scala:544-558 — substream onPull delivers firstPush or held nextElement (perspective 1 & 3)
  action substreamPullDeliversPending: bool = all {
    not(stageCompleted),
    not(stageFailed),
    activeSubstreams > 0,
    (firstPushPending > 0 or hasNextElement),
    val nextFirst = if (firstPushPending > 0) (firstPushPending - 1) else firstPushPending
    val nextHasElem = if (firstPushPending > 0) hasNextElement else false
    val shouldComplete = upstreamClosed and (nextFirst == 0) and not(nextHasElem)
    all {
      opMode' = opMode,
      allowRecreation' = allowRecreation,
      eagerCancel' = eagerCancel,
      activeSubstreams' = if (shouldComplete) 0 else activeSubstreams,
      closedSubstreams' = closedSubstreams,
      firstPushPending' = nextFirst,
      hasNextElement' = nextHasElem,
      keepGoing' = if (shouldComplete) false else (nextFirst > 0 or upstreamClosed or downstreamClosed),
      upstreamClosed' = upstreamClosed,
      downstreamClosed' = downstreamClosed,
      stageCompleted' = shouldComplete,
      stageFailed' = stageFailed,
      exceededMaxSubstreams' = exceededMaxSubstreams,
      completedWhileFirstPushPending' = completedWhileFirstPushPending,
      reentrantDoublePull' = reentrantDoublePull,
      leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
    }
  }

  // StreamOfStreams.scala:511-520, 560-566, 719-728 — substream cancel or subscription timeout
  // Perspective 2: clears nextElement/firstPush, updates closedSubstreams per allowRecreation,
  // and completes/cancels master if eagerCancel or (downstreamClosed and last substream).
  action substreamCancelOrTimeout: bool = all {
    not(stageCompleted),
    not(stageFailed),
    activeSubstreams > 0,
    val nextActive = activeSubstreams - 1
    val nextClosed = nextClosedAfterSubstreamClose(closedSubstreams, allowRecreation)
    val nextFirst = if (firstPushPending > nextActive) nextActive else firstPushPending
    val finishStage = eagerCancel or ((downstreamClosed or upstreamClosed) and nextActive == 0)
    all {
      opMode' = opMode,
      allowRecreation' = allowRecreation,
      eagerCancel' = eagerCancel,
      activeSubstreams' = if (finishStage) 0 else nextActive,
      closedSubstreams' = nextClosed,
      firstPushPending' = if (finishStage) 0 else nextFirst,
      hasNextElement' = false,
      keepGoing' = if (finishStage) false else keepGoing,
      upstreamClosed' = if (finishStage) true else upstreamClosed,
      downstreamClosed' = if (finishStage) true else downstreamClosed,
      stageCompleted' = finishStage,
      stageFailed' = stageFailed,
      exceededMaxSubstreams' = exceededMaxSubstreams,
      completedWhileFirstPushPending' = completedWhileFirstPushPending,
      reentrantDoublePull' = reentrantDoublePull,
      leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
    }
  }

  // StreamOfStreams.scala:464 — upstream finish: defer completion if firstPushPending > 0 or hasNextElement
  action onUpstreamFinish: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    val canCompleteNow = (firstPushPending == 0) and not(hasNextElement)
    all {
      opMode' = opMode,
      allowRecreation' = allowRecreation,
      eagerCancel' = eagerCancel,
      activeSubstreams' = if (canCompleteNow) 0 else activeSubstreams,
      closedSubstreams' = closedSubstreams,
      firstPushPending' = firstPushPending,
      hasNextElement' = hasNextElement,
      keepGoing' = not(canCompleteNow),
      upstreamClosed' = true,
      downstreamClosed' = downstreamClosed,
      stageCompleted' = canCompleteNow,
      stageFailed' = stageFailed,
      exceededMaxSubstreams' = exceededMaxSubstreams,
      completedWhileFirstPushPending' = completedWhileFirstPushPending,
      reentrantDoublePull' = reentrantDoublePull,
      leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
    }
  }

  // StreamOfStreams.scala:466, 637-640 — master downstream cancel: keepGoing while active substreams remain
  action onMasterDownstreamCancel: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(downstreamClosed),
    val canCancelNow = (activeSubstreams == 0)
    all {
      opMode' = opMode,
      allowRecreation' = allowRecreation,
      eagerCancel' = eagerCancel,
      activeSubstreams' = activeSubstreams,
      closedSubstreams' = closedSubstreams,
      firstPushPending' = firstPushPending,
      hasNextElement' = hasNextElement,
      keepGoing' = not(canCancelNow),
      upstreamClosed' = if (canCancelNow) true else upstreamClosed,
      downstreamClosed' = true,
      stageCompleted' = canCancelNow,
      stageFailed' = stageFailed,
      exceededMaxSubstreams' = exceededMaxSubstreams,
      completedWhileFirstPushPending' = completedWhileFirstPushPending,
      reentrantDoublePull' = reentrantDoublePull,
      leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
    }
  }

  // Perspective 2: upstream failure aborts master and all active substreams cleanly
  action onUpstreamFailureAbort: bool = all {
    not(stageCompleted),
    not(stageFailed),
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    activeSubstreams' = 0,
    closedSubstreams' = closedSubstreams,
    firstPushPending' = 0,
    hasNextElement' = false,
    keepGoing' = false,
    upstreamClosed' = true,
    downstreamClosed' = true,
    stageCompleted' = false,
    stageFailed' = true,
    exceededMaxSubstreams' = exceededMaxSubstreams,
    completedWhileFirstPushPending' = completedWhileFirstPushPending,
    reentrantDoublePull' = reentrantDoublePull,
    leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
  }

  action idle: bool = all {
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    activeSubstreams' = activeSubstreams,
    closedSubstreams' = closedSubstreams,
    firstPushPending' = firstPushPending,
    hasNextElement' = hasNextElement,
    keepGoing' = keepGoing,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    exceededMaxSubstreams' = exceededMaxSubstreams,
    completedWhileFirstPushPending' = completedWhileFirstPushPending,
    reentrantDoublePull' = reentrantDoublePull,
    leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
  }

  action step: bool = any {
    configureSplitEagerCancel,
    enableRecreationMode,
    openSubstream,
    rejectOverMaxSubstreamsStop,
    resumeSkipOnError,
    holdNextElementBackpressure,
    substreamPullDeliversPending,
    substreamCancelOrTimeout,
    onUpstreamFinish,
    onMasterDownstreamCancel,
    onUpstreamFailureAbort,
    idle,
  }

  // --- Invariants ---
  val budgetNeverExceeded =
    not(exceededMaxSubstreams) and ((activeSubstreams + closedSubstreams) <= MAX_SUBSTREAMS)

  val firstPushKeptAliveBeforeComplete =
    not(completedWhileFirstPushPending) and
    (stageCompleted implies (firstPushPending == 0 and not(hasNextElement) and activeSubstreams == 0))

  val abortDrainsAllSubstreams =
    not(leakedSubstreamOnAbort) and
    (stageFailed implies (activeSubstreams == 0 and firstPushPending == 0 and not(hasNextElement)))

  val noReentrantDoublePull = not(reentrantDoublePull)

  val invariant = and {
    budgetNeverExceeded,
    firstPushKeptAliveBeforeComplete,
    abortDrainsAllSubstreams,
    noReentrantDoublePull,
  }

  // --- Negative-control bug actions ---
  // Bug 1: open substream ignoring maxSubstreams limit
  action bugExceedMaxSubstreams: bool = all {
    (activeSubstreams + closedSubstreams) == MAX_SUBSTREAMS,
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    activeSubstreams' = activeSubstreams + 1,
    closedSubstreams' = closedSubstreams,
    firstPushPending' = firstPushPending + 1,
    hasNextElement' = hasNextElement,
    keepGoing' = keepGoing,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    exceededMaxSubstreams' = true,
    completedWhileFirstPushPending' = completedWhileFirstPushPending,
    reentrantDoublePull' = reentrantDoublePull,
    leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
  }

  // Bug 2 (Perspective 1): complete stage on upstream finish while firstPushPending > 0
  action bugCompleteDroppingFirstPush: bool = all {
    firstPushPending > 0,
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    activeSubstreams' = activeSubstreams,
    closedSubstreams' = closedSubstreams,
    firstPushPending' = firstPushPending,
    hasNextElement' = hasNextElement,
    keepGoing' = false,
    upstreamClosed' = true,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = true,
    stageFailed' = stageFailed,
    exceededMaxSubstreams' = exceededMaxSubstreams,
    completedWhileFirstPushPending' = true,
    reentrantDoublePull' = reentrantDoublePull,
    leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
  }

  // Bug 3 (Perspective 2 - Drop leak): fail stage without closing active substreams
  action bugAbortLeaksActiveSubstream: bool = all {
    activeSubstreams > 0,
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    activeSubstreams' = activeSubstreams,
    closedSubstreams' = closedSubstreams,
    firstPushPending' = firstPushPending,
    hasNextElement' = hasNextElement,
    keepGoing' = false,
    upstreamClosed' = true,
    downstreamClosed' = true,
    stageCompleted' = false,
    stageFailed' = true,
    exceededMaxSubstreams' = exceededMaxSubstreams,
    completedWhileFirstPushPending' = completedWhileFirstPushPending,
    reentrantDoublePull' = reentrantDoublePull,
    leakedSubstreamOnAbort' = true,
  }

  // Bug 4 (Perspective 3 - Re-entry): substream onPull re-entrantly issues duplicate pull(in)
  action bugReentrantDoublePull: bool = all {
    activeSubstreams > 0,
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    activeSubstreams' = activeSubstreams,
    closedSubstreams' = closedSubstreams,
    firstPushPending' = firstPushPending,
    hasNextElement' = hasNextElement,
    keepGoing' = keepGoing,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    exceededMaxSubstreams' = exceededMaxSubstreams,
    completedWhileFirstPushPending' = completedWhileFirstPushPending,
    reentrantDoublePull' = true,
    leakedSubstreamOnAbort' = leakedSubstreamOnAbort,
  }

  action mutantStep: bool = any { step, bugExceedMaxSubstreams }

  // --- Positive witness runs ---
  run groupByBudgetAndBackpressureTest =
    init
      .then(openSubstream)
      .then(openSubstream)
      .then(resumeSkipOnError)
      .then(holdNextElementBackpressure)
      .then(onUpstreamFinish)
      .then(substreamPullDeliversPending)
      .then(substreamPullDeliversPending)
      .then(substreamPullDeliversPending)
      .expect(and {
        invariant,
        isValidMaxSubstreams(2),
        not(isValidMaxSubstreams(0)),
        not(canOpenSubstream(2, 0, 2)),
        stageCompleted,
        activeSubstreams == 0,
      })

  run groupByRecreationAndMasterCancelTest =
    init
      .then(enableRecreationMode)
      .then(openSubstream)
      .then(substreamCancelOrTimeout)
      .then(openSubstream)
      .then(onMasterDownstreamCancel)
      .then(substreamCancelOrTimeout)
      .expect(and {
        invariant,
        nextClosedAfterSubstreamClose(0, true) == 0,
        nextClosedAfterSubstreamClose(0, false) == 1,
        closedSubstreams == 0,
        stageCompleted,
      })

  run splitEagerCancelAndAbortTest =
    init
      .then(configureSplitEagerCancel)
      .then(openSubstream)
      .then(substreamCancelOrTimeout)
      .expect(and {
        invariant,
        stageCompleted,
        activeSubstreams == 0,
      })

  run groupByOverMaxFailsTest =
    init
      .then(openSubstream)
      .then(openSubstream)
      .then(rejectOverMaxSubstreamsStop)
      .expect(and {
        invariant,
        stageFailed,
        activeSubstreams == 0,
      })

  run upstreamFailureAbortsSubstreamsTest =
    init
      .then(openSubstream)
      .then(onUpstreamFailureAbort)
      .expect(and {
        invariant,
        stageFailed,
        activeSubstreams == 0,
      })

  // --- Negative-control runs ---
  run bugExceedMaxSubstreamsTest =
    init
      .then(openSubstream)
      .then(openSubstream)
      .then(bugExceedMaxSubstreams)
      .expect(not(budgetNeverExceeded) and not(invariant))

  run bugCompleteDroppingFirstPushTest =
    init
      .then(openSubstream)
      .then(bugCompleteDroppingFirstPush)
      .expect(not(firstPushKeptAliveBeforeComplete) and not(invariant))

  run bugAbortLeaksActiveSubstreamTest =
    init
      .then(openSubstream)
      .then(bugAbortLeaksActiveSubstream)
      .expect(not(abortDrainsAllSubstreams) and not(invariant))

  run bugReentrantDoublePullTest =
    init
      .then(openSubstream)
      .then(bugReentrantDoublePull)
      .expect(not(noReentrantDoublePull) and not(invariant))
}
