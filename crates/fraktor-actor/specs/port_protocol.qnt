// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of a single GraphInterpreter connection's
// port protocol (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:46-58,646-728,884-935
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:735-752,872-893
module port_protocol {
  var inReady: bool
  var pulling: bool
  var pushing: bool
  var outReady: bool
  var inClosed: bool
  var outClosed: bool
  var inFailed: bool
  var queued: bool

  var pullsDelivered: int
  var pushesSent: int
  var pushesDelivered: int
  var completeDelivered: int
  var failDelivered: int
  var cancelDelivered: int

  var pushWithoutPull: bool
  var pushAfterCancel: bool
  var closedBeforePendingPush: bool

  action init: bool = all {
    inReady' = true,
    pulling' = false,
    pushing' = false,
    outReady' = false,
    inClosed' = false,
    outClosed' = false,
    inFailed' = false,
    queued' = false,
    pullsDelivered' = 0,
    pushesSent' = 0,
    pushesDelivered' = 0,
    completeDelivered' = 0,
    failDelivered' = 0,
    cancelDelivered' = 0,
    pushWithoutPull' = false,
    pushAfterCancel' = false,
    closedBeforePendingPush' = false,
  }

  // GraphStage.scala:735-752 — downstream pulls inlet when InReady and not InClosed.
  action pullIn: bool = all {
    inReady,
    not(inClosed),
    inReady' = false,
    pulling' = true,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = if (not(outClosed)) true else queued,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  // GraphInterpreter.scala:659-660,720-728 — deliver PULL to upstream outHandler.
  action deliverPull: bool = all {
    queued,
    pulling,
    not(outClosed),
    not(inClosed),
    inReady' = inReady,
    pulling' = false,
    pushing' = pushing,
    outReady' = true,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    pullsDelivered' = pullsDelivered + 1,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  // GraphStage.scala:872-893 — upstream pushes outlet when OutReady and neither side closed.
  action pushOut: bool = all {
    outReady,
    not(outClosed),
    not(inClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = true,
    outReady' = false,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = true,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent + 1,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  // GraphInterpreter.scala:655-656,688-692,709-717 — deliver PUSH to downstream inHandler.
  // If outClosed is already set (push followed by complete/fail), re-enqueue for the closing signal.
  action deliverPush: bool = all {
    queued,
    pushing,
    not(inClosed),
    inReady' = true,
    pulling' = pulling,
    pushing' = false,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = outClosed,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered + 1,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = (pushAfterCancel or inClosed),
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  // GraphInterpreter.scala:884-897 — upstream completes outlet.
  action completeOut: bool = all {
    not(outClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = true,
    inFailed' = inFailed,
    queued' = if (not(inClosed) and not(pushing) and not(pulling)) true else queued,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  // GraphInterpreter.scala:900-917 — upstream fails outlet.
  action failOut: bool = all {
    not(outClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = true,
    inFailed' = if (not(inClosed)) true else inFailed,
    queued' = if (not(inClosed) and not(pulling) and not(pushing)) true else queued,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  // GraphInterpreter.scala:920-935 — downstream cancels inlet.
  action cancelIn: bool = all {
    not(inClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = true,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = if (not(outClosed) and not(pulling) and not(pushing)) true else queued,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  // GraphInterpreter.scala:663-673 — deliver CANCEL to upstream outHandler.
  action deliverCancel: bool = all {
    queued,
    inClosed,
    not(outClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = true,
    inFailed' = inFailed,
    queued' = false,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered + 1,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  // GraphInterpreter.scala:674-687 — deliver COMPLETE or FAIL once no push is pending.
  action deliverCompleteOrFail: bool = all {
    queued,
    outClosed,
    not(inClosed),
    not(pushing),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = true,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = if (not(inFailed)) completeDelivered + 1 else completeDelivered,
    failDelivered' = if (inFailed) failDelivered + 1 else failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  // GraphInterpreter.scala:648-695 — when both ends are already closed, processEvent
  // matches none of PUSH/PULL/CANCEL/COMPLETIONS and drops the stale queued event silently.
  action dropStaleClosedEvent: bool = all {
    queued,
    inClosed,
    outClosed,
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  action idle: bool = all {
    inClosed,
    outClosed,
    not(queued),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = queued,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  action step = any {
    pullIn,
    deliverPull,
    pushOut,
    deliverPush,
    completeOut,
    failOut,
    cancelIn,
    deliverCancel,
    deliverCompleteOrFail,
    dropStaleClosedEvent,
    idle,
  }

  // --- Leaf invariants ---

  val atMostOneActivePhase: bool = and {
    not(inReady and pulling),
    not(pulling and outReady),
    not(outReady and pushing),
    not(pushing and inReady),
    not(pulling and pushing),
    not(inReady and outReady),
  }

  val noPushWithoutPull: bool = not(pushWithoutPull) and pushesSent <= pullsDelivered

  val noPushDeliveredAfterCancel: bool = not(pushAfterCancel)

  val pendingPushDeliveredBeforeClose: bool =
    not(closedBeforePendingPush) and ((completeDelivered + failDelivered > 0) implies pushesDelivered == pushesSent)

  val terminalSignalAtMostOnce: bool =
    completeDelivered + failDelivered <= 1
      and cancelDelivered <= 1
      and (completeDelivered + failDelivered == 0 or cancelDelivered == 0)

  val failedFlagRequiresOutClosed: bool = inFailed implies outClosed

  val invariant = and {
    atMostOneActivePhase,
    noPushWithoutPull,
    noPushDeliveredAfterCancel,
    pendingPushDeliveredBeforeClose,
    terminalSignalAtMostOnce,
    failedFlagRequiresOutClosed,
  }

  // --- Negative-control defect actions (not in step) ---

  action bugPushWithoutPull: bool = all {
    not(outReady),
    not(outClosed),
    not(inClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = true,
    outReady' = false,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = true,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent + 1,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = true,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  action bugDeliverPushAfterCancel: bool = all {
    queued,
    pushing,
    inClosed,
    inReady' = true,
    pulling' = pulling,
    pushing' = false,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered + 1,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = (pushAfterCancel or inClosed),
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  action bugDeliverCloseBeforePendingPush: bool = all {
    queued,
    outClosed,
    not(inClosed),
    pushing,
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = true,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = false,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = if (not(inFailed)) completeDelivered + 1 else completeDelivered,
    failDelivered' = if (inFailed) failDelivered + 1 else failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = true,
  }

  action bugDoubleComplete: bool = all {
    completeDelivered == 1,
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = queued,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered + 1,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  action bugDoublePull: bool = all {
    inReady,
    not(inClosed),
    inReady' = true,
    pulling' = true,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = outClosed,
    inFailed' = inFailed,
    queued' = true,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  action bugFailWithoutOutClosed: bool = all {
    not(outClosed),
    inReady' = inReady,
    pulling' = pulling,
    pushing' = pushing,
    outReady' = outReady,
    inClosed' = inClosed,
    outClosed' = false,
    inFailed' = true,
    queued' = true,
    pullsDelivered' = pullsDelivered,
    pushesSent' = pushesSent,
    pushesDelivered' = pushesDelivered,
    completeDelivered' = completeDelivered,
    failDelivered' = failDelivered,
    cancelDelivered' = cancelDelivered,
    pushWithoutPull' = pushWithoutPull,
    pushAfterCancel' = pushAfterCancel,
    closedBeforePendingPush' = closedBeforePendingPush,
  }

  // Mutant step for Apalache negative-control verification
  action mutantStep: bool = any { step, bugPushWithoutPull }

  // --- Positive witness runs ---

  run singleElementPullPushCompleteTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .then(completeOut)
      .then(deliverPush)
      .then(deliverCompleteOrFail)
      .expect(and {
        invariant,
        pushesDelivered == 1,
        completeDelivered == 1,
        failDelivered == 0,
        inClosed,
        outClosed,
      })

  run failAfterPendingPushDeliversElementFirstTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .then(failOut)
      .then(deliverPush)
      .then(deliverCompleteOrFail)
      .expect(and {
        invariant,
        pushesDelivered == 1,
        failDelivered == 1,
        completeDelivered == 0,
        inClosed,
        outClosed,
      })

  run cancelBeforePushDeliversCancelOnlyTest =
    init
      .then(cancelIn)
      .then(deliverCancel)
      .then(idle)
      .expect(and {
        invariant,
        pushesDelivered == 0,
        cancelDelivered == 1,
        completeDelivered == 0,
        failDelivered == 0,
        inClosed,
        outClosed,
      })

  // --- Negative-control runs ---

  run bugPushWithoutPullTest =
    init
      .then(bugPushWithoutPull)
      .expect(not(noPushWithoutPull) and not(invariant))

  run bugDeliverPushAfterCancelTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .then(cancelIn)
      .then(bugDeliverPushAfterCancel)
      .expect(not(noPushDeliveredAfterCancel) and not(invariant))

  run bugDeliverCloseBeforePendingPushTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .then(completeOut)
      .then(bugDeliverCloseBeforePendingPush)
      .expect(not(pendingPushDeliveredBeforeClose) and not(invariant))

  run bugDoubleCompleteTest =
    init
      .then(completeOut)
      .then(deliverCompleteOrFail)
      .then(bugDoubleComplete)
      .expect(not(terminalSignalAtMostOnce) and not(invariant))

  run bugDoublePullTest =
    init
      .then(bugDoublePull)
      .expect(not(atMostOneActivePhase) and not(invariant))

  run bugFailWithoutOutClosedTest =
    init
      .then(bugFailWithoutOutClosed)
      .expect(not(failedFlagRequiresOutClosed) and not(invariant))
}
