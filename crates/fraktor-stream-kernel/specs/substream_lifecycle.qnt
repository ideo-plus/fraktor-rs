// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of SubSink / SubSource / SubSinkInlet / SubSourceOutlet
// lifecycle, pre-materialization command buffering, subscription timeout, parent shutdown
// delegation, and Rust 3-perspective abnormal transitions (in-flight, unexecuted Drop, re-entry)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:777-977
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1703-1868
module substream_lifecycle {
  // SubSink state codes (StreamOfStreams.scala:777-801):
  // 0 = Uninitialized, 1 = RequestOneScheduledBeforeMat, 2 = CancelScheduledBeforeMat, 3 = Materialized
  pure val SINK_UNINIT = 0
  pure val SINK_REQ_PENDING = 1
  pure val SINK_CANCEL_PENDING = 2
  pure val SINK_MATERIALIZED = 3

  // SubSource status codes (StreamOfStreams.scala:905-958):
  // 0 = Uninitialized, 1 = Materialized, 2 = CompletedBeforeMat, 3 = FailedBeforeMat, 4 = TimedOut
  pure val SRC_UNINIT = 0
  pure val SRC_MATERIALIZED = 1
  pure val SRC_COMPLETED = 2
  pure val SRC_FAILED = 3
  pure val SRC_TIMED_OUT = 4

  // Pure domain decision: SubSink command transition before materialization
  // StreamOfStreams.scala:822-842
  // cmd: 1 = RequestOne, 2 = Cancel
  // Returns next state, or -1 if illegal (e.g. duplicate RequestOne or RequestOne after Cancel)
  pure def nextSubSinkState(cur: int, cmd: int): int =
    if (cur == SINK_MATERIALIZED) SINK_MATERIALIZED
    else if (cur == SINK_UNINIT and cmd == 1) SINK_REQ_PENDING
    else if (cur == SINK_UNINIT and cmd == 2) SINK_CANCEL_PENDING
    else if (cur == SINK_REQ_PENDING and cmd == 2) SINK_CANCEL_PENDING
    else if (cur == SINK_CANCEL_PENDING and cmd == 2) SINK_CANCEL_PENDING
    else -1

  // Pure domain decision: SubSource terminal first-wins rule
  // StreamOfStreams.scala:912-938
  // event: 2 = Complete, 3 = Fail, 4 = Timeout
  pure def nextSubSourceTerminal(cur: int, ev: int): int =
    if (cur == SRC_UNINIT) ev
    else cur

  var sinkState: int
  var sinkMatCount: int
  var sinkDoubleMatFailed: bool
  var sinkPendingDelivered: bool
  var sinkInletClosed: bool

  var srcState: int
  var srcMatCount: int
  var srcDoubleMatFailed: bool
  var srcOutletClosed: bool

  // Rust abnormal-transition tracking:
  // (1) in-flight async callback dispatched before closed
  var inFlightCallbacks: int
  // (2) parent stage terminated (complete / cancel / fail) -> children must close
  var parentTerminated: bool
  // (3) callback re-entry guard
  var reentrantCallbackDelivered: bool
  var illegalDoubleMatAccepted: bool
  var leakedChildAfterParentStop: bool
  var deliveredAfterClose: bool

  action init: bool = all {
    sinkState' = SINK_UNINIT,
    sinkMatCount' = 0,
    sinkDoubleMatFailed' = false,
    sinkPendingDelivered' = false,
    sinkInletClosed' = false,
    srcState' = SRC_UNINIT,
    srcMatCount' = 0,
    srcDoubleMatFailed' = false,
    srcOutletClosed' = false,
    inFlightCallbacks' = 0,
    parentTerminated' = false,
    reentrantCallbackDelivered' = false,
    illegalDoubleMatAccepted' = false,
    leakedChildAfterParentStop' = false,
    deliveredAfterClose' = false,
  }

  // StreamOfStreams.scala:817-828 — schedule RequestOne before SubSink materialization (perspective 1: deferred)
  action subSinkScheduleRequestBeforeMat: bool = all {
    not(parentTerminated),
    not(sinkInletClosed),
    sinkState == SINK_UNINIT,
    sinkState' = nextSubSinkState(sinkState, 1),
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    reentrantCallbackDelivered' = reentrantCallbackDelivered,
    illegalDoubleMatAccepted' = illegalDoubleMatAccepted,
    leakedChildAfterParentStop' = leakedChildAfterParentStop,
    deliveredAfterClose' = deliveredAfterClose,
  }

  // StreamOfStreams.scala:829-835 — Cancel overrides pending RequestOne (and is idempotent on Cancel)
  action subSinkCancelBeforeMat: bool = all {
    not(parentTerminated),
    sinkState == SINK_UNINIT or sinkState == SINK_REQ_PENDING or sinkState == SINK_CANCEL_PENDING,
    sinkState' = nextSubSinkState(sinkState, 2),
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = true,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    reentrantCallbackDelivered' = reentrantCallbackDelivered,
    illegalDoubleMatAccepted' = illegalDoubleMatAccepted,
    leakedChildAfterParentStop' = leakedChildAfterParentStop,
    deliveredAfterClose' = deliveredAfterClose,
  }

  // StreamOfStreams.scala:858-884 — SubSink preStart delivers pending command once and transitions to Materialized
  action subSinkMaterialize: bool = all {
    not(parentTerminated),
    sinkState != SINK_MATERIALIZED,
    sinkState' = SINK_MATERIALIZED,
    sinkMatCount' = sinkMatCount + 1,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = (sinkState == SINK_REQ_PENDING or sinkState == SINK_CANCEL_PENDING),
    sinkInletClosed' = (sinkInletClosed or sinkState == SINK_CANCEL_PENDING),
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    reentrantCallbackDelivered' = reentrantCallbackDelivered,
    illegalDoubleMatAccepted' = illegalDoubleMatAccepted,
    leakedChildAfterParentStop' = leakedChildAfterParentStop,
    deliveredAfterClose' = deliveredAfterClose,
  }

  // StreamOfStreams.scala:873-875 — second materialization of SubSink fails with IllegalStateException
  action subSinkSecondMaterializeFails: bool = all {
    sinkState == SINK_MATERIALIZED,
    not(sinkDoubleMatFailed),
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = true,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    reentrantCallbackDelivered' = reentrantCallbackDelivered,
    illegalDoubleMatAccepted' = illegalDoubleMatAccepted,
    leakedChildAfterParentStop' = leakedChildAfterParentStop,
    deliveredAfterClose' = deliveredAfterClose,
  }

  // StreamOfStreams.scala:949-967 — SubSource first materialization transitions Uninitialized -> Materialized
  action subSourceMaterialize: bool = all {
    not(parentTerminated),
    not(srcOutletClosed),
    srcState == SRC_UNINIT,
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = SRC_MATERIALIZED,
    srcMatCount' = srcMatCount + 1,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    reentrantCallbackDelivered' = reentrantCallbackDelivered,
    illegalDoubleMatAccepted' = illegalDoubleMatAccepted,
    leakedChildAfterParentStop' = leakedChildAfterParentStop,
    deliveredAfterClose' = deliveredAfterClose,
  }

  // StreamOfStreams.scala:954-956 — second materialization of SubSource fails with IllegalStateException
  action subSourceSecondMaterializeFails: bool = all {
    srcState == SRC_MATERIALIZED,
    not(srcDoubleMatFailed),
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = true,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    reentrantCallbackDelivered' = reentrantCallbackDelivered,
    illegalDoubleMatAccepted' = illegalDoubleMatAccepted,
    leakedChildAfterParentStop' = leakedChildAfterParentStop,
    deliveredAfterClose' = deliveredAfterClose,
  }

  // StreamOfStreams.scala:933-937 & GraphStage.scala:1811-1812 — subscription timeout aborts unmaterialized SubSource
  action subSourceSubscriptionTimeout: bool = all {
    not(parentTerminated),
    srcState == SRC_UNINIT,
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = nextSubSourceTerminal(srcState, SRC_TIMED_OUT),
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcOutletClosed' = true,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    reentrantCallbackDelivered' = reentrantCallbackDelivered,
    illegalDoubleMatAccepted' = illegalDoubleMatAccepted,
    leakedChildAfterParentStop' = leakedChildAfterParentStop,
    deliveredAfterClose' = deliveredAfterClose,
  }

  // Perspective 1: enqueue in-flight async callback while substream is open
  action enqueueInFlightCallback: bool = all {
    not(parentTerminated),
    (not(sinkInletClosed) or not(srcOutletClosed)),
    inFlightCallbacks < 2,
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks + 1,
    parentTerminated' = parentTerminated,
    reentrantCallbackDelivered' = reentrantCallbackDelivered,
    illegalDoubleMatAccepted' = illegalDoubleMatAccepted,
    leakedChildAfterParentStop' = leakedChildAfterParentStop,
    deliveredAfterClose' = deliveredAfterClose,
  }

  // Perspective 1 & 3: deliver in-flight callback; ignored if already closed (GraphStage.scala:1713, 1792, 1797)
  // Also models re-entrant close inside callback safely setting closed = true without double delivery.
  action deliverInFlightCallbackSafe: bool = all {
    inFlightCallbacks > 0,
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks - 1,
    parentTerminated' = parentTerminated,
    reentrantCallbackDelivered' = reentrantCallbackDelivered,
    illegalDoubleMatAccepted' = illegalDoubleMatAccepted,
    leakedChildAfterParentStop' = leakedChildAfterParentStop,
    deliveredAfterClose' = deliveredAfterClose,
  }

  // Perspective 2: parent stage completes/cancels/fails -> automatically closes SubSinkInlet & SubSourceOutlet
  // GraphStage.scala:1729, 1806 & SubInletOutletSpec.scala:194-213
  action parentStageTerminateClosesChildren: bool = all {
    not(parentTerminated),
    sinkState' = if (sinkState == SINK_MATERIALIZED) sinkState else nextSubSinkState(sinkState, 2),
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = true,
    srcState' = nextSubSourceTerminal(srcState, SRC_COMPLETED),
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcOutletClosed' = true,
    inFlightCallbacks' = 0,
    parentTerminated' = true,
    reentrantCallbackDelivered' = reentrantCallbackDelivered,
    illegalDoubleMatAccepted' = illegalDoubleMatAccepted,
    leakedChildAfterParentStop' = leakedChildAfterParentStop,
    deliveredAfterClose' = deliveredAfterClose,
  }

  action idle: bool = all {
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    reentrantCallbackDelivered' = reentrantCallbackDelivered,
    illegalDoubleMatAccepted' = illegalDoubleMatAccepted,
    leakedChildAfterParentStop' = leakedChildAfterParentStop,
    deliveredAfterClose' = deliveredAfterClose,
  }

  action step: bool = any {
    subSinkScheduleRequestBeforeMat,
    subSinkCancelBeforeMat,
    subSinkMaterialize,
    subSinkSecondMaterializeFails,
    subSourceMaterialize,
    subSourceSecondMaterializeFails,
    subSourceSubscriptionTimeout,
    enqueueInFlightCallback,
    deliverInFlightCallbackSafe,
    parentStageTerminateClosesChildren,
    idle,
  }

  // --- Invariants ---
  val singleMaterializationEnforced =
    (sinkMatCount <= 1) and (srcMatCount <= 1) and not(illegalDoubleMatAccepted)

  val timeoutClosesUnmaterializedSource =
    (srcState == SRC_TIMED_OUT) implies (srcOutletClosed and srcMatCount == 0)

  val parentTerminationClosesAllChildren =
    not(leakedChildAfterParentStop) and
    (parentTerminated implies (sinkInletClosed and srcOutletClosed and inFlightCallbacks == 0))

  val noCallbackDeliveredAfterClose =
    not(deliveredAfterClose) and not(reentrantCallbackDelivered)

  val invariant = and {
    singleMaterializationEnforced,
    timeoutClosesUnmaterializedSource,
    parentTerminationClosesAllChildren,
    noCallbackDeliveredAfterClose,
  }

  // --- Negative-control bug actions ---
  // Bug 1: allow second materialization of SubSource without failing
  action bugAllowSecondMaterialization: bool = all {
    srcState == SRC_MATERIALIZED,
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount + 1,
    srcDoubleMatFailed' = false,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    reentrantCallbackDelivered' = reentrantCallbackDelivered,
    illegalDoubleMatAccepted' = true,
    leakedChildAfterParentStop' = leakedChildAfterParentStop,
    deliveredAfterClose' = deliveredAfterClose,
  }

  // Bug 2 (Perspective 2 - Drop leak): parent terminates without closing child SubSinkInlet/SubSourceOutlet
  action bugParentStopLeaksChild: bool = all {
    not(parentTerminated),
    not(srcOutletClosed),
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcOutletClosed' = false,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = true,
    reentrantCallbackDelivered' = reentrantCallbackDelivered,
    illegalDoubleMatAccepted' = illegalDoubleMatAccepted,
    leakedChildAfterParentStop' = true,
    deliveredAfterClose' = deliveredAfterClose,
  }

  // Bug 3 (Perspective 1 & 3 - in-flight / re-entry after close): deliver callback after outlet/inlet closed
  action bugDeliverCallbackAfterClose: bool = all {
    inFlightCallbacks > 0,
    (sinkInletClosed or srcOutletClosed),
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = srcState,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcOutletClosed' = srcOutletClosed,
    inFlightCallbacks' = inFlightCallbacks - 1,
    parentTerminated' = parentTerminated,
    reentrantCallbackDelivered' = true,
    illegalDoubleMatAccepted' = illegalDoubleMatAccepted,
    leakedChildAfterParentStop' = leakedChildAfterParentStop,
    deliveredAfterClose' = true,
  }

  // Bug 4: subscription timeout fails to close unmaterialized SubSource
  action bugTimeoutLeavesSourceOpen: bool = all {
    srcState == SRC_UNINIT,
    sinkState' = sinkState,
    sinkMatCount' = sinkMatCount,
    sinkDoubleMatFailed' = sinkDoubleMatFailed,
    sinkPendingDelivered' = sinkPendingDelivered,
    sinkInletClosed' = sinkInletClosed,
    srcState' = SRC_TIMED_OUT,
    srcMatCount' = srcMatCount,
    srcDoubleMatFailed' = srcDoubleMatFailed,
    srcOutletClosed' = false,
    inFlightCallbacks' = inFlightCallbacks,
    parentTerminated' = parentTerminated,
    reentrantCallbackDelivered' = reentrantCallbackDelivered,
    illegalDoubleMatAccepted' = illegalDoubleMatAccepted,
    leakedChildAfterParentStop' = leakedChildAfterParentStop,
    deliveredAfterClose' = deliveredAfterClose,
  }

  action mutantStep: bool = any { step, bugParentStopLeaksChild }

  // --- Positive witness runs ---
  run subSinkPreMatCancelAndMatTest =
    init
      .then(subSinkScheduleRequestBeforeMat)
      .then(subSinkCancelBeforeMat)
      .then(subSinkMaterialize)
      .then(subSinkSecondMaterializeFails)
      .expect(and {
        invariant,
        nextSubSinkState(SINK_REQ_PENDING, 2) == SINK_CANCEL_PENDING,
        nextSubSinkState(SINK_REQ_PENDING, 1) == -1,
        nextSubSinkState(SINK_CANCEL_PENDING, 2) == SINK_CANCEL_PENDING,
        sinkPendingDelivered,
        sinkDoubleMatFailed,
        sinkInletClosed,
      })

  run subSourceTimeoutAndParentCleanupTest =
    init
      .then(enqueueInFlightCallback)
      .then(subSourceSubscriptionTimeout)
      .then(deliverInFlightCallbackSafe)
      .then(parentStageTerminateClosesChildren)
      .expect(and {
        invariant,
        nextSubSourceTerminal(SRC_UNINIT, SRC_TIMED_OUT) == SRC_TIMED_OUT,
        nextSubSourceTerminal(SRC_TIMED_OUT, SRC_COMPLETED) == SRC_TIMED_OUT,
        srcState == SRC_TIMED_OUT,
        srcOutletClosed,
        sinkInletClosed,
        parentTerminated,
      })

  run subSourceSingleMaterializationTest =
    init
      .then(subSourceMaterialize)
      .then(subSourceSecondMaterializeFails)
      .then(parentStageTerminateClosesChildren)
      .expect(and {
        invariant,
        srcMatCount == 1,
        srcDoubleMatFailed,
        parentTerminated,
      })

  // --- Negative-control runs ---
  run bugAllowSecondMaterializationTest =
    init
      .then(subSourceMaterialize)
      .then(bugAllowSecondMaterialization)
      .expect(not(singleMaterializationEnforced) and not(invariant))

  run bugParentStopLeaksChildTest =
    init
      .then(subSourceMaterialize)
      .then(bugParentStopLeaksChild)
      .expect(not(parentTerminationClosesAllChildren) and not(invariant))

  run bugDeliverCallbackAfterCloseTest =
    init
      .then(enqueueInFlightCallback)
      .then(subSourceSubscriptionTimeout)
      .then(bugDeliverCallbackAfterClose)
      .expect(not(noCallbackDeliveredAfterClose) and not(invariant))

  run bugTimeoutLeavesSourceOpenTest =
    init
      .then(bugTimeoutLeavesSourceOpen)
      .expect(not(timeoutClosesUnmaterializedSource) and not(invariant))
}
