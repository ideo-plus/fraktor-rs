// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of Throttle (Shaping / Enforcing, TokenBucket,
// supervision on costCalculation, upstream finish while delayed element pending)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Throttle.scala:39-115
//   - stream/src/main/scala/org/apache/pekko/stream/ThrottleMode.scala:24-50
//   - actor/src/main/scala/org/apache/pekko/util/TokenBucket.scala:19-98
module throttle_token_bucket {
  pure val BURST_CAP = 2

  // mode: 0 = Shaping, 1 = Enforcing
  var mode: int
  var tokens: int
  var timerActive: bool
  var hasDelayedElem: bool
  var upstreamClosed: bool
  var stageFailed: bool
  var stageCompleted: bool
  var emittedCount: int
  var enforcingDelayedWithoutFail: bool
  var completedBeforeDelayedEmit: bool
  var bucketResetOnResume: bool

  action init: bool = all {
    mode' = 0,
    tokens' = BURST_CAP,
    timerActive' = false,
    hasDelayedElem' = false,
    upstreamClosed' = false,
    stageFailed' = false,
    stageCompleted' = false,
    emittedCount' = 0,
    enforcingDelayedWithoutFail' = false,
    completedBeforeDelayedEmit' = false,
    bucketResetOnResume' = false,
  }

  // Switch to Enforcing mode before processing
  action selectEnforcingMode: bool = all {
    mode == 0,
    emittedCount == 0,
    not(timerActive),
    not(stageFailed),
    not(stageCompleted),
    mode' = 1,
    tokens' = tokens,
    timerActive' = timerActive,
    hasDelayedElem' = hasDelayedElem,
    upstreamClosed' = upstreamClosed,
    stageFailed' = stageFailed,
    stageCompleted' = stageCompleted,
    emittedCount' = emittedCount,
    enforcingDelayedWithoutFail' = enforcingDelayedWithoutFail,
    completedBeforeDelayedEmit' = completedBeforeDelayedEmit,
    bucketResetOnResume' = bucketResetOnResume,
  }

  // TokenBucket.scala:55-68 — refill bounded by BURST_CAP
  action refillToken: bool = all {
    not(stageFailed),
    not(stageCompleted),
    tokens < BURST_CAP,
    mode' = mode,
    tokens' = tokens + 1,
    timerActive' = timerActive,
    hasDelayedElem' = hasDelayedElem,
    upstreamClosed' = upstreamClosed,
    stageFailed' = stageFailed,
    stageCompleted' = stageCompleted,
    emittedCount' = emittedCount,
    enforcingDelayedWithoutFail' = enforcingDelayedWithoutFail,
    completedBeforeDelayedEmit' = completedBeforeDelayedEmit,
    bucketResetOnResume' = bucketResetOnResume,
  }

  // Throttle.scala:91-93 — sufficient tokens emits immediately
  action pushWithinBudget: bool = all {
    not(stageFailed),
    not(stageCompleted),
    not(upstreamClosed),
    not(timerActive),
    tokens >= 1,
    emittedCount < 3,
    mode' = mode,
    tokens' = tokens - 1,
    timerActive' = timerActive,
    hasDelayedElem' = hasDelayedElem,
    upstreamClosed' = upstreamClosed,
    stageFailed' = stageFailed,
    stageCompleted' = stageCompleted,
    emittedCount' = emittedCount + 1,
    enforcingDelayedWithoutFail' = enforcingDelayedWithoutFail,
    completedBeforeDelayedEmit' = completedBeforeDelayedEmit,
    bucketResetOnResume' = bucketResetOnResume,
  }

  // Throttle.scala:94-100 — deficit in Shaping schedules timer; in Enforcing fails with RateExceededException
  action pushOverBudget: bool = all {
    not(stageFailed),
    not(stageCompleted),
    not(upstreamClosed),
    not(timerActive),
    tokens == 0,
    mode' = mode,
    tokens' = 0,
    timerActive' = (mode == 0),
    hasDelayedElem' = (mode == 0),
    upstreamClosed' = upstreamClosed,
    stageFailed' = (mode == 1),
    stageCompleted' = stageCompleted,
    emittedCount' = emittedCount,
    enforcingDelayedWithoutFail' = enforcingDelayedWithoutFail,
    completedBeforeDelayedEmit' = completedBeforeDelayedEmit,
    bucketResetOnResume' = bucketResetOnResume,
  }

  // Throttle.scala:76-90 — costCalculation failure with Resume/Restart skips element without resetting bucket
  action costFnResumeSkip: bool = all {
    not(stageFailed),
    not(stageCompleted),
    not(upstreamClosed),
    not(timerActive),
    mode' = mode,
    tokens' = tokens,
    timerActive' = timerActive,
    hasDelayedElem' = hasDelayedElem,
    upstreamClosed' = upstreamClosed,
    stageFailed' = stageFailed,
    stageCompleted' = stageCompleted,
    emittedCount' = emittedCount,
    enforcingDelayedWithoutFail' = enforcingDelayedWithoutFail,
    completedBeforeDelayedEmit' = completedBeforeDelayedEmit,
    bucketResetOnResume' = bucketResetOnResume,
  }

  // Throttle.scala:69-72 — upstream finish defers completion when Shaping timer is active
  action onUpstreamFinish: bool = all {
    not(stageFailed),
    not(stageCompleted),
    not(upstreamClosed),
    mode' = mode,
    tokens' = tokens,
    timerActive' = timerActive,
    hasDelayedElem' = hasDelayedElem,
    upstreamClosed' = true,
    stageFailed' = stageFailed,
    stageCompleted' = not(timerActive),
    emittedCount' = emittedCount,
    enforcingDelayedWithoutFail' = enforcingDelayedWithoutFail,
    completedBeforeDelayedEmit' = completedBeforeDelayedEmit,
    bucketResetOnResume' = bucketResetOnResume,
  }

  // Throttle.scala:105-109 — timer fires, emits held element, then completes if upstream closed
  action onTimerEmit: bool = all {
    not(stageFailed),
    not(stageCompleted),
    timerActive,
    hasDelayedElem,
    mode' = mode,
    tokens' = tokens,
    timerActive' = false,
    hasDelayedElem' = false,
    upstreamClosed' = upstreamClosed,
    stageFailed' = stageFailed,
    stageCompleted' = upstreamClosed,
    emittedCount' = emittedCount + 1,
    enforcingDelayedWithoutFail' = enforcingDelayedWithoutFail,
    completedBeforeDelayedEmit' = completedBeforeDelayedEmit,
    bucketResetOnResume' = bucketResetOnResume,
  }

  action idle: bool = all {
    mode' = mode,
    tokens' = tokens,
    timerActive' = timerActive,
    hasDelayedElem' = hasDelayedElem,
    upstreamClosed' = upstreamClosed,
    stageFailed' = stageFailed,
    stageCompleted' = stageCompleted,
    emittedCount' = emittedCount,
    enforcingDelayedWithoutFail' = enforcingDelayedWithoutFail,
    completedBeforeDelayedEmit' = completedBeforeDelayedEmit,
    bucketResetOnResume' = bucketResetOnResume,
  }

  action step: bool = any {
    selectEnforcingMode,
    refillToken,
    pushWithinBudget,
    pushOverBudget,
    costFnResumeSkip,
    onUpstreamFinish,
    onTimerEmit,
    idle,
  }

  // --- Invariants ---
  val tokensWithinBounds = tokens >= 0 and tokens <= BURST_CAP
  val enforcingFailsOnDeficit = not(enforcingDelayedWithoutFail) and ((mode == 1) implies not(timerActive))
  val upstreamFinishWaitsForDelayedElem = not(completedBeforeDelayedEmit) and (stageCompleted implies not(hasDelayedElem))
  val resumeDoesNotResetBucket = not(bucketResetOnResume)

  val invariant = and {
    tokensWithinBounds,
    enforcingFailsOnDeficit,
    upstreamFinishWaitsForDelayedElem,
    resumeDoesNotResetBucket,
  }

  // --- Negative-control bug actions ---
  action bugTokensExceedBurst: bool = all {
    tokens == BURST_CAP,
    mode' = mode,
    tokens' = tokens + 1,
    timerActive' = timerActive,
    hasDelayedElem' = hasDelayedElem,
    upstreamClosed' = upstreamClosed,
    stageFailed' = stageFailed,
    stageCompleted' = stageCompleted,
    emittedCount' = emittedCount,
    enforcingDelayedWithoutFail' = enforcingDelayedWithoutFail,
    completedBeforeDelayedEmit' = completedBeforeDelayedEmit,
    bucketResetOnResume' = bucketResetOnResume,
  }

  action bugEnforcingDelaysInsteadOfFail: bool = all {
    mode == 1,
    tokens == 0,
    mode' = mode,
    tokens' = tokens,
    timerActive' = true,
    hasDelayedElem' = true,
    upstreamClosed' = upstreamClosed,
    stageFailed' = false,
    stageCompleted' = stageCompleted,
    emittedCount' = emittedCount,
    enforcingDelayedWithoutFail' = true,
    completedBeforeDelayedEmit' = completedBeforeDelayedEmit,
    bucketResetOnResume' = bucketResetOnResume,
  }

  action bugCompleteBeforeDelayedElemEmitted: bool = all {
    timerActive,
    hasDelayedElem,
    mode' = mode,
    tokens' = tokens,
    timerActive' = timerActive,
    hasDelayedElem' = hasDelayedElem,
    upstreamClosed' = true,
    stageFailed' = stageFailed,
    stageCompleted' = true,
    emittedCount' = emittedCount,
    enforcingDelayedWithoutFail' = enforcingDelayedWithoutFail,
    completedBeforeDelayedEmit' = true,
    bucketResetOnResume' = bucketResetOnResume,
  }

  action bugResetBucketOnResume: bool = all {
    tokens == 0,
    mode' = mode,
    tokens' = BURST_CAP,
    timerActive' = timerActive,
    hasDelayedElem' = hasDelayedElem,
    upstreamClosed' = upstreamClosed,
    stageFailed' = stageFailed,
    stageCompleted' = stageCompleted,
    emittedCount' = emittedCount,
    enforcingDelayedWithoutFail' = enforcingDelayedWithoutFail,
    completedBeforeDelayedEmit' = completedBeforeDelayedEmit,
    bucketResetOnResume' = true,
  }

  action mutantStep: bool = any { step, bugEnforcingDelaysInsteadOfFail }

  // --- Positive witness runs ---
  run shapingDelayAndUpstreamFinishTest =
    init
      .then(pushWithinBudget)
      .then(pushWithinBudget)
      .then(costFnResumeSkip)
      .then(pushOverBudget)
      .then(onUpstreamFinish)
      .then(onTimerEmit)
      .expect(and {
        invariant,
        emittedCount == 3,
        stageCompleted,
        not(hasDelayedElem),
      })

  run enforcingFailOnDeficitTest =
    init
      .then(selectEnforcingMode)
      .then(pushWithinBudget)
      .then(pushWithinBudget)
      .then(refillToken)
      .then(pushWithinBudget)
      .then(pushOverBudget)
      .expect(and {
        invariant,
        stageFailed,
        not(timerActive),
      })

  // --- Negative-control runs ---
  run bugTokensExceedBurstTest =
    init
      .then(bugTokensExceedBurst)
      .expect(not(tokensWithinBounds) and not(invariant))

  run bugEnforcingDelaysInsteadOfFailTest =
    init
      .then(selectEnforcingMode)
      .then(pushWithinBudget)
      .then(pushWithinBudget)
      .then(bugEnforcingDelaysInsteadOfFail)
      .expect(not(enforcingFailsOnDeficit) and not(invariant))

  run bugCompleteBeforeDelayedElemEmittedTest =
    init
      .then(pushWithinBudget)
      .then(pushWithinBudget)
      .then(pushOverBudget)
      .then(bugCompleteBeforeDelayedElemEmitted)
      .expect(not(upstreamFinishWaitsForDelayedElem) and not(invariant))

  run bugResetBucketOnResumeTest =
    init
      .then(pushWithinBudget)
      .then(pushWithinBudget)
      .then(bugResetBucketOnResume)
      .expect(not(resumeDoesNotResetBucket) and not(invariant))
}
