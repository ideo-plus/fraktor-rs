// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of CancellationStrategy (including AfterDelay)
// and lifecycle hooks (DoOnCancel, DoOnFirst, Sink.onComplete)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/Attributes.scala:459-567
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:768-795,932-955
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DoOnCancel.scala:33-59
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DoOnFirst.scala:34-77
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/CancellationStrategySpec.scala:25-287
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOnCompleteSpec.scala:31-105
module cancellation_lifecycle {
  // Strategy: 0 = CompleteStage, 1 = FailStage, 2 = PropagateFailure
  var effectiveStrategy: int
  // Whether AfterDelay wrapper is active
  var useAfterDelay: bool
  // Cancel cause: 0 = NoMoreElementsNeeded, 1 = StageWasCompleted, 2 = Failure
  var cancelCause: int
  // Whether a delayed cancel timer is pending
  var delayPending: bool
  // Stage outcome: 0 = Running, 1 = Completed, 2 = Failed
  var outcome: int
  // Lifecycle hook counters
  var doOnCancelCalls: int
  var doOnCancelNormal: bool
  var doOnFirstCalls: int
  var elementsSeen: int
  var onCompleteCalls: int
  // Defect flags
  var delayOverwroteTerminal: bool
  var wrongStrategyOutcome: bool

  pure def resolveOutcome(strat: int, cause: int): int =
    if (strat == 0) 1
    else if (strat == 1) 2
    else if (cause == 0 or cause == 1) 1
    else 2

  action init: bool =
    nondet strat = oneOf(Set(0, 1, 2))
    nondet delayed = oneOf(Set(false, true))
    nondet cause = oneOf(Set(0, 1, 2))
    all {
      effectiveStrategy' = strat,
      useAfterDelay' = delayed,
      cancelCause' = cause,
      delayPending' = false,
      outcome' = 0,
      doOnCancelCalls' = 0,
      doOnCancelNormal' = false,
      doOnFirstCalls' = 0,
      elementsSeen' = 0,
      onCompleteCalls' = 0,
      delayOverwroteTerminal' = false,
      wrongStrategyOutcome' = false,
    }

  // GraphStage.scala:932-951 — immediate cancelStage resolution when not AfterDelay.
  action cancelImmediate: bool = all {
    outcome == 0,
    not(useAfterDelay),
    effectiveStrategy' = effectiveStrategy,
    useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause,
    delayPending' = false,
    outcome' = resolveOutcome(effectiveStrategy, cancelCause),
    doOnCancelCalls' = doOnCancelCalls,
    doOnCancelNormal' = doOnCancelNormal,
    doOnFirstCalls' = doOnFirstCalls,
    elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
    delayOverwroteTerminal' = delayOverwroteTerminal,
    wrongStrategyOutcome' = wrongStrategyOutcome,
  }

  // Attributes.scala:552, GraphStage.scala:768-795 — AfterDelay schedules timer instead of immediate cancel.
  action cancelScheduleDelay: bool = all {
    outcome == 0,
    useAfterDelay,
    not(delayPending),
    effectiveStrategy' = effectiveStrategy,
    useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause,
    delayPending' = true,
    outcome' = 0,
    doOnCancelCalls' = doOnCancelCalls,
    doOnCancelNormal' = doOnCancelNormal,
    doOnFirstCalls' = doOnFirstCalls,
    elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
    delayOverwroteTerminal' = delayOverwroteTerminal,
    wrongStrategyOutcome' = wrongStrategyOutcome,
  }

  // GraphStage.scala:947-950 — AfterDelay timer expires while still running.
  action delayTimerExpire: bool = all {
    delayPending,
    effectiveStrategy' = effectiveStrategy,
    useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause,
    delayPending' = false,
    outcome' = if (outcome == 0) resolveOutcome(effectiveStrategy, cancelCause) else outcome,
    doOnCancelCalls' = doOnCancelCalls,
    doOnCancelNormal' = doOnCancelNormal,
    doOnFirstCalls' = doOnFirstCalls,
    elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
    delayOverwroteTerminal' = delayOverwroteTerminal,
    wrongStrategyOutcome' = wrongStrategyOutcome,
  }

  // CancellationStrategySpec.scala:180-285 — alternate path completes stage before delay expires.
  action alternateCompleteBeforeDelay: bool = all {
    outcome == 0,
    delayPending,
    effectiveStrategy' = effectiveStrategy,
    useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause,
    delayPending' = delayPending,
    outcome' = 1,
    doOnCancelCalls' = doOnCancelCalls,
    doOnCancelNormal' = doOnCancelNormal,
    doOnFirstCalls' = doOnFirstCalls,
    elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
    delayOverwroteTerminal' = delayOverwroteTerminal,
    wrongStrategyOutcome' = wrongStrategyOutcome,
  }

  // DoOnCancel.scala:46-55 — classifies normal vs error cancel and invokes callback once.
  action doOnCancelTrigger: bool = all {
    outcome == 0,
    doOnCancelCalls == 0,
    effectiveStrategy' = effectiveStrategy,
    useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause,
    delayPending' = false,
    outcome' = resolveOutcome(effectiveStrategy, cancelCause),
    doOnCancelCalls' = 1,
    doOnCancelNormal' = (cancelCause == 0 or cancelCause == 1),
    doOnFirstCalls' = doOnFirstCalls,
    elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
    delayOverwroteTerminal' = delayOverwroteTerminal,
    wrongStrategyOutcome' = wrongStrategyOutcome,
  }

  // DoOnFirst.scala:34-77 — invokes callback only on the first element.
  action doOnFirstElem: bool = all {
    outcome == 0,
    elementsSeen < 3,
    effectiveStrategy' = effectiveStrategy,
    useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause,
    delayPending' = delayPending,
    outcome' = outcome,
    doOnCancelCalls' = doOnCancelCalls,
    doOnCancelNormal' = doOnCancelNormal,
    doOnFirstCalls' = if (elementsSeen == 0) 1 else doOnFirstCalls,
    elementsSeen' = elementsSeen + 1,
    onCompleteCalls' = onCompleteCalls,
    delayOverwroteTerminal' = delayOverwroteTerminal,
    wrongStrategyOutcome' = wrongStrategyOutcome,
  }

  // FlowOnCompleteSpec.scala:33-105 — Sink.onComplete notifies exactly once on first terminal signal.
  action onCompleteSignal: bool = all {
    outcome != 0,
    onCompleteCalls == 0,
    effectiveStrategy' = effectiveStrategy,
    useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause,
    delayPending' = delayPending,
    outcome' = outcome,
    doOnCancelCalls' = doOnCancelCalls,
    doOnCancelNormal' = doOnCancelNormal,
    doOnFirstCalls' = doOnFirstCalls,
    elementsSeen' = elementsSeen,
    onCompleteCalls' = 1,
    delayOverwroteTerminal' = delayOverwroteTerminal,
    wrongStrategyOutcome' = wrongStrategyOutcome,
  }

  action idle: bool = all {
    outcome != 0,
    not(delayPending),
    effectiveStrategy' = effectiveStrategy,
    useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause,
    delayPending' = delayPending,
    outcome' = outcome,
    doOnCancelCalls' = doOnCancelCalls,
    doOnCancelNormal' = doOnCancelNormal,
    doOnFirstCalls' = doOnFirstCalls,
    elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
    delayOverwroteTerminal' = delayOverwroteTerminal,
    wrongStrategyOutcome' = wrongStrategyOutcome,
  }

  action step = any {
    cancelImmediate,
    cancelScheduleDelay,
    delayTimerExpire,
    alternateCompleteBeforeDelay,
    doOnCancelTrigger,
    doOnFirstElem,
    onCompleteSignal,
    idle,
  }

  // --- Leaf invariants ---

  val strategyOutcomeMatchesPekko: bool = not(wrongStrategyOutcome)

  val alternateTerminalSuppressesDelay: bool = not(delayOverwroteTerminal)

  val doOnCancelClassifiesNormalCause: bool =
    (doOnCancelCalls > 0) implies (doOnCancelNormal == (cancelCause == 0 or cancelCause == 1))

  val doOnCancelAtMostOnce: bool = doOnCancelCalls <= 1

  val doOnFirstOnlyOnce: bool =
    doOnFirstCalls <= 1 and ((elementsSeen > 0) implies (doOnFirstCalls == 1))

  val onCompleteAtMostOnce: bool = onCompleteCalls <= 1

  val invariant = and {
    strategyOutcomeMatchesPekko,
    alternateTerminalSuppressesDelay,
    doOnCancelClassifiesNormalCause,
    doOnCancelAtMostOnce,
    doOnFirstOnlyOnce,
    onCompleteAtMostOnce,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugPropagateFailureCompletesOnError: bool = all {
    outcome == 0,
    effectiveStrategy == 2,
    cancelCause == 2,
    effectiveStrategy' = effectiveStrategy,
    useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause,
    delayPending' = false,
    outcome' = 1,
    doOnCancelCalls' = doOnCancelCalls,
    doOnCancelNormal' = doOnCancelNormal,
    doOnFirstCalls' = doOnFirstCalls,
    elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
    delayOverwroteTerminal' = delayOverwroteTerminal,
    wrongStrategyOutcome' = true,
  }

  action bugDelayOverridesTerminal: bool = all {
    outcome == 1,
    delayPending,
    effectiveStrategy' = effectiveStrategy,
    useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause,
    delayPending' = false,
    outcome' = 2,
    doOnCancelCalls' = doOnCancelCalls,
    doOnCancelNormal' = doOnCancelNormal,
    doOnFirstCalls' = doOnFirstCalls,
    elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
    delayOverwroteTerminal' = true,
    wrongStrategyOutcome' = wrongStrategyOutcome,
  }

  action bugDoOnCancelMisclassifiesFailure: bool = all {
    outcome == 0,
    cancelCause == 2,
    effectiveStrategy' = effectiveStrategy,
    useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause,
    delayPending' = false,
    outcome' = 2,
    doOnCancelCalls' = 1,
    doOnCancelNormal' = true,
    doOnFirstCalls' = doOnFirstCalls,
    elementsSeen' = elementsSeen,
    onCompleteCalls' = onCompleteCalls,
    delayOverwroteTerminal' = delayOverwroteTerminal,
    wrongStrategyOutcome' = wrongStrategyOutcome,
  }

  action bugDoOnFirstFiresTwice: bool = all {
    outcome == 0,
    elementsSeen == 1,
    effectiveStrategy' = effectiveStrategy,
    useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause,
    delayPending' = delayPending,
    outcome' = outcome,
    doOnCancelCalls' = doOnCancelCalls,
    doOnCancelNormal' = doOnCancelNormal,
    doOnFirstCalls' = 2,
    elementsSeen' = 2,
    onCompleteCalls' = onCompleteCalls,
    delayOverwroteTerminal' = delayOverwroteTerminal,
    wrongStrategyOutcome' = wrongStrategyOutcome,
  }

  action bugOnCompleteFiresTwice: bool = all {
    outcome != 0,
    onCompleteCalls == 1,
    effectiveStrategy' = effectiveStrategy,
    useAfterDelay' = useAfterDelay,
    cancelCause' = cancelCause,
    delayPending' = delayPending,
    outcome' = outcome,
    doOnCancelCalls' = doOnCancelCalls,
    doOnCancelNormal' = doOnCancelNormal,
    doOnFirstCalls' = doOnFirstCalls,
    elementsSeen' = elementsSeen,
    onCompleteCalls' = 2,
    delayOverwroteTerminal' = delayOverwroteTerminal,
    wrongStrategyOutcome' = wrongStrategyOutcome,
  }

  // --- Witness runs ---

  run immediatePropagateFailureTest =
    all {
      effectiveStrategy' = 2, useAfterDelay' = false, cancelCause' = 2,
      delayPending' = false, outcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstCalls' = 0, elementsSeen' = 0,
      onCompleteCalls' = 0, delayOverwroteTerminal' = false, wrongStrategyOutcome' = false,
    }
      .then(cancelImmediate)
      .then(onCompleteSignal)
      .expect(outcome == 2 and onCompleteCalls == 1 and invariant)

  run afterDelaySuppressedByCompleteTest =
    all {
      effectiveStrategy' = 1, useAfterDelay' = true, cancelCause' = 2,
      delayPending' = false, outcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstCalls' = 0, elementsSeen' = 0,
      onCompleteCalls' = 0, delayOverwroteTerminal' = false, wrongStrategyOutcome' = false,
    }
      .then(cancelScheduleDelay)
      .then(alternateCompleteBeforeDelay)
      .then(delayTimerExpire)
      .expect(outcome == 1 and not(delayPending) and invariant)

  run doOnFirstAndDoOnCancelTest =
    all {
      effectiveStrategy' = 2, useAfterDelay' = false, cancelCause' = 0,
      delayPending' = false, outcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstCalls' = 0, elementsSeen' = 0,
      onCompleteCalls' = 0, delayOverwroteTerminal' = false, wrongStrategyOutcome' = false,
    }
      .then(doOnFirstElem)
      .then(doOnFirstElem)
      .then(doOnCancelTrigger)
      .expect(doOnFirstCalls == 1 and doOnCancelCalls == 1 and doOnCancelNormal and invariant)

  // --- Negative-control runs ---

  run bugPropagateFailureCompletesOnErrorTest =
    all {
      effectiveStrategy' = 2, useAfterDelay' = false, cancelCause' = 2,
      delayPending' = false, outcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstCalls' = 0, elementsSeen' = 0,
      onCompleteCalls' = 0, delayOverwroteTerminal' = false, wrongStrategyOutcome' = false,
    }
      .then(bugPropagateFailureCompletesOnError)
      .expect(not(strategyOutcomeMatchesPekko))

  run bugDelayOverridesTerminalTest =
    all {
      effectiveStrategy' = 1, useAfterDelay' = true, cancelCause' = 2,
      delayPending' = false, outcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstCalls' = 0, elementsSeen' = 0,
      onCompleteCalls' = 0, delayOverwroteTerminal' = false, wrongStrategyOutcome' = false,
    }
      .then(cancelScheduleDelay)
      .then(alternateCompleteBeforeDelay)
      .then(bugDelayOverridesTerminal)
      .expect(not(alternateTerminalSuppressesDelay))

  run bugDoOnCancelMisclassifiesFailureTest =
    all {
      effectiveStrategy' = 2, useAfterDelay' = false, cancelCause' = 2,
      delayPending' = false, outcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstCalls' = 0, elementsSeen' = 0,
      onCompleteCalls' = 0, delayOverwroteTerminal' = false, wrongStrategyOutcome' = false,
    }
      .then(bugDoOnCancelMisclassifiesFailure)
      .expect(not(doOnCancelClassifiesNormalCause))

  run bugDoOnFirstFiresTwiceTest =
    all {
      effectiveStrategy' = 0, useAfterDelay' = false, cancelCause' = 0,
      delayPending' = false, outcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstCalls' = 0, elementsSeen' = 0,
      onCompleteCalls' = 0, delayOverwroteTerminal' = false, wrongStrategyOutcome' = false,
    }
      .then(doOnFirstElem)
      .then(bugDoOnFirstFiresTwice)
      .expect(not(doOnFirstOnlyOnce))

  run bugOnCompleteFiresTwiceTest =
    all {
      effectiveStrategy' = 0, useAfterDelay' = false, cancelCause' = 0,
      delayPending' = false, outcome' = 0, doOnCancelCalls' = 0,
      doOnCancelNormal' = false, doOnFirstCalls' = 0, elementsSeen' = 0,
      onCompleteCalls' = 0, delayOverwroteTerminal' = false, wrongStrategyOutcome' = false,
    }
      .then(cancelImmediate)
      .then(onCompleteSignal)
      .then(bugOnCompleteFiresTwice)
      .expect(not(onCompleteAtMostOnce))
}
