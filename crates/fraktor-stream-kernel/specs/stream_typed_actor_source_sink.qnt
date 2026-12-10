// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of stream-typed ActorSource and ActorSink
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:24-108
//   - stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSink.scala:24-114
//   - stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:36-177
//
// Includes Rust-specific abnormal transition perspectives (2026-12-10):
//   1) In-flight / deferred ack wait between element send and ack reply (including send-before-ack failure)
//   2) Unexecuted Drop after enqueue (downstream cancel / immediate completion [backpressure only] / target actor stop)
//   3) Re-entrant synchronous ack callback during message send
module stream_typed_actor_source_sink {
  // ActorSource pre-creation configuration (fixed at creation)
  var sourceApiMode: str       // "actor_ref" | "backpressure"
  var sourceOverflowConfig: str // "dropBuffer" | "fail" | "backpressure"
  var sourceState: str         // "unmaterialized" | "rejected_invalid_config" | "running" | "draining" | "completed" | "failed" | "cancelled"
  var sourceBufLen: int        // 0..2 (reachable up to 2 via sourceEnqueueBuffered)
  var sourceAwaitingAck: bool  // backpressure variant: in-flight element awaiting ack
  var sourceActorAlive: bool
  var sourceDroppedOnCancel: int

  // ActorSink state (backpressure init/ack protocol)
  var sinkState: str           // "uninit" | "awaiting_init_ack" | "ready" | "awaiting_elem_ack" | "completed" | "failed" | "cancelled"
  var sinkInitSent: bool
  var sinkSentElems: int
  var sinkTerminalSentCount: int // 0 or 1 (onCompleteMessage / onFailureMessage sent at most once)
  var sinkTargetAlive: bool

  // Protocol / re-entry violation flags
  var sentBeforeAck: bool
  var reentrantDoubleSend: bool

  action initWith(apiMode: str, overflowCfg: str): bool = all {
    sourceApiMode' = apiMode,
    sourceOverflowConfig' = overflowCfg,
    sourceState' = "unmaterialized",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' = false,
    sourceDroppedOnCancel' = 0,
    sinkState' = "uninit",
    sinkInitSent' = false,
    sinkSentElems' = 0,
    sinkTerminalSentCount' = 0,
    sinkTargetAlive' = true,
    sentBeforeAck' = false,
    reentrantDoubleSend' = false,
  }

  action init: bool = {
    nondet apiMode = Set("actor_ref", "backpressure").oneOf()
    nondet overflowCfg = Set("dropBuffer", "fail", "backpressure").oneOf()
    initWith(apiMode, overflowCfg)
  }

  // ActorSource.scala:36-37,59-70 — reject OverflowStrategy.backpressure BEFORE actor creation; materialize valid configs
  action sourceCreateOrReject: bool = all {
    sourceState == "unmaterialized",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' =
      if (sourceApiMode == "actor_ref" and sourceOverflowConfig == "backpressure")
        "rejected_invalid_config"
      else
        "running",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' =
      not(sourceApiMode == "actor_ref" and sourceOverflowConfig == "backpressure"),
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSource.scala:30-35 — buffered actorRef enqueues up to bufferSize (2) without awaiting ack
  action sourceEnqueueBuffered: bool = all {
    sourceApiMode == "actor_ref",
    sourceState == "running",
    sourceBufLen < 2,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen + 1,
    sourceAwaitingAck' = false,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSource.scala:74-75 — actorRefWithBackpressure accepts element when not awaiting ack
  action sourceEnqueueBackpressure: bool = all {
    sourceApiMode == "backpressure",
    sourceState == "running",
    not(sourceAwaitingAck),
    sourceBufLen == 0,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = 1,
    sourceAwaitingAck' = true,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSource.scala:76 — sending a second message before ack fails stream, drops buffer, stops actor
  action sourceSendBeforeAckFails: bool = all {
    sourceApiMode == "backpressure",
    sourceState == "running",
    sourceAwaitingAck,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = "failed",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' = false,
    sourceDroppedOnCancel' = sourceDroppedOnCancel + sourceBufLen,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSource.scala:74-75 — emit buffered element downstream and send ack to ackTo
  action sourceEmitAndAck: bool = all {
    (sourceState == "running" or sourceState == "draining"),
    sourceBufLen > 0,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen - 1,
    sourceAwaitingAck' = false,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSource.scala:42-45,66,78-79 — CompletionStrategy.Draining (always used by actor_ref; selectable in backpressure)
  action sourceMatchCompleteDraining: bool = all {
    sourceState == "running",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = if (sourceBufLen == 0) "completed" else "draining",
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = if (sourceBufLen == 0) false else sourceAwaitingAck,
    sourceActorAlive' = if (sourceBufLen == 0) false else true,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSource.scala:78-79,99 — CompletionStrategy.Immediately (backpressure variant ONLY)
  action sourceMatchCompleteImmediately: bool = all {
    sourceApiMode == "backpressure",
    sourceState == "running",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = "completed",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' = false,
    sourceDroppedOnCancel' = sourceDroppedOnCancel + sourceBufLen,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSource.scala:43-44 — finish draining once buffer is empty
  action sourceFinishDrain: bool = all {
    sourceState == "draining",
    sourceBufLen == 0,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = "completed",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' = false,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSource.scala:46-49,81-84 — failureMatcher fails immediately even while draining
  action sourceMatchFailure: bool = all {
    (sourceState == "running" or sourceState == "draining"),
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = "failed",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' = false,
    sourceDroppedOnCancel' = sourceDroppedOnCancel + sourceBufLen,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSource.scala:51,86 + Rust abnormal transition (2): cancel drops buffer & stops actor
  action sourceCancelDrop: bool = all {
    (sourceState == "running" or sourceState == "draining"),
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = "cancelled",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' = false,
    sourceDroppedOnCancel' = sourceDroppedOnCancel + sourceBufLen,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSink.scala:48,66-79 — first message is always onInitMessage(ackRef)
  action sinkSendInit: bool = all {
    sinkState == "uninit",
    sinkTargetAlive,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = "awaiting_init_ack",
    sinkInitSent' = true,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSink.scala:48-50 — actor sends ackMessage (or any ack) -> sink ready
  action sinkReceiveAck: bool = all {
    (sinkState == "awaiting_init_ack" or sinkState == "awaiting_elem_ack"),
    sinkTargetAlive,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = "ready",
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSink.scala:50-51 + Rust abnormal transition (1): send element and wait for deferred ack
  action sinkSendElement: bool = all {
    sinkState == "ready",
    sinkInitSent,
    sinkTargetAlive,
    sinkSentElems < 3,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = "awaiting_elem_ack",
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems + 1,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // Rust abnormal transition (3): synchronous re-entrant ack during send returns cleanly to ready
  action sinkReentrantAckSerialized: bool = all {
    sinkState == "ready",
    sinkInitSent,
    sinkTargetAlive,
    sinkSentElems < 3,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = "ready",
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems + 1,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = false,
  }

  // ActorSink.scala:54-57 — upstream completes -> send onCompleteMessage once
  action sinkComplete: bool = all {
    (sinkState == "ready" or sinkState == "awaiting_init_ack" or sinkState == "awaiting_elem_ack"),
    sinkTargetAlive,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = "completed",
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount + 1,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSink.scala:56-57 — upstream fails -> send onFailureMessage once
  action sinkFail: bool = all {
    (sinkState == "ready" or sinkState == "awaiting_init_ack" or sinkState == "awaiting_elem_ack"),
    sinkTargetAlive,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = "failed",
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount + 1,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSink.scala:53 + Rust abnormal transition (2): target actor terminates -> stream cancelled
  action sinkTargetTerminates: bool = all {
    sinkTargetAlive,
    (sinkState != "completed" and sinkState != "failed" and sinkState != "cancelled"),
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = "cancelled",
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = false,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action idle: bool = all {
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action step: bool = any {
    sourceCreateOrReject,
    sourceEnqueueBuffered,
    sourceEnqueueBackpressure,
    sourceSendBeforeAckFails,
    sourceEmitAndAck,
    sourceMatchCompleteDraining,
    sourceMatchCompleteImmediately,
    sourceFinishDrain,
    sourceMatchFailure,
    sourceCancelDrop,
    sinkSendInit,
    sinkReceiveAck,
    sinkSendElement,
    sinkReentrantAckSerialized,
    sinkComplete,
    sinkFail,
    sinkTargetTerminates,
    idle,
  }

  // --- Invariants ---
  val sourceBufferWithinBound = sourceBufLen >= 0 and sourceBufLen <= 2
  val sourceBackpressureOverflowRejected =
    ((sourceApiMode == "actor_ref" and sourceOverflowConfig == "backpressure")
      implies (sourceState != "running" and not(sourceActorAlive))) and
    ((sourceState == "rejected_invalid_config")
      implies (sourceApiMode == "actor_ref" and sourceOverflowConfig == "backpressure"))
  val sourceTerminalStopsActorAndClearsBuf =
    (sourceState == "completed" or sourceState == "failed" or sourceState == "cancelled" or sourceState == "rejected_invalid_config")
      implies (not(sourceActorAlive) and sourceBufLen == 0 and not(sourceAwaitingAck))
  val sinkInitPrecedesElements = (sinkSentElems > 0) implies sinkInitSent
  val sinkBackpressureAckObeyed = not(sentBeforeAck)
  val sinkTerminalMessageAtMostOnce = sinkTerminalSentCount <= 1
  val sinkDeadTargetCancelsStream =
    not(sinkTargetAlive) implies sinkState == "cancelled"
  val noReentrantDoubleSend = not(reentrantDoubleSend)

  val invariant = and {
    sourceBufferWithinBound,
    sourceBackpressureOverflowRejected,
    sourceTerminalStopsActorAndClearsBuf,
    sinkInitPrecedesElements,
    sinkBackpressureAckObeyed,
    sinkTerminalMessageAtMostOnce,
    sinkDeadTargetCancelsStream,
    noReentrantDoubleSend,
  }

  // --- Negative-control bug actions ---
  action bugSinkSendBeforeInitOrAck: bool = all {
    sinkState == "uninit",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = "awaiting_elem_ack",
    sinkInitSent' = false,
    sinkSentElems' = sinkSentElems + 1,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = true,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action bugSourceLeakActorAfterCancel: bool = all {
    sourceState == "running",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = "cancelled",
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = true,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action bugSinkDoubleTerminalMessage: bool = all {
    sinkState == "completed",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = "failed",
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount + 1,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action bugSinkIgnoreTargetTermination: bool = all {
    sinkTargetAlive,
    sinkState == "ready",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = "ready",
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = false,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action bugReentrantDoubleSend: bool = all {
    sinkState == "ready",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkState' = "awaiting_elem_ack",
    sinkInitSent' = sinkInitSent,
    sinkSentElems' = sinkSentElems + 2,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = true,
  }

  action mutantStep: bool = any { step, bugSinkSendBeforeInitOrAck }

  // --- Positive witness runs ---
  // Reaches full buffer capacity (2) in actor_ref mode, drains on CompletionStrategy.Draining, then completes
  run actorSourceDrainAndAckTest =
    initWith("actor_ref", "dropBuffer")
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBuffered)
      .then(sourceEnqueueBuffered)
      .then(sourceMatchCompleteDraining)
      .then(sourceEmitAndAck)
      .then(sourceEmitAndAck)
      .then(sourceFinishDrain)
      .expect(and {
        invariant,
        sourceState == "completed",
        not(sourceActorAlive),
        sourceBufLen == 0,
      })

  run actorSourceBackpressureSendBeforeAckFailsTest =
    initWith("backpressure", "dropBuffer")
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBackpressure)
      .then(sourceSendBeforeAckFails)
      .expect(and {
        invariant,
        sourceState == "failed",
        not(sourceActorAlive),
        sourceBufLen == 0,
        sourceDroppedOnCancel == 1,
      })

  // Immediate completion is restricted to backpressure variant (ActorSource.scala:78-79,99)
  run actorSourceImmediateCompletionAndRejectOverflowTest =
    initWith("backpressure", "dropBuffer")
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBackpressure)
      .then(sourceMatchCompleteImmediately)
      .expect(and {
        invariant,
        sourceState == "completed",
        not(sourceActorAlive),
        sourceBufLen == 0,
        sourceDroppedOnCancel == 1,
      })

  run actorSourceFailAndCancelDropTest =
    initWith("actor_ref", "dropBuffer")
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBuffered)
      .then(sourceMatchCompleteDraining)
      .then(sourceMatchFailure)
      .expect(and {
        invariant,
        sourceState == "failed",
        sourceDroppedOnCancel == 1,
        not(sourceActorAlive),
      })

  // Rejects OverflowStrategy.backpressure BEFORE actor creation (ActorSource.scala:36-37)
  run actorSourceRejectBackpressureOverflowTest =
    initWith("actor_ref", "backpressure")
      .then(sourceCreateOrReject)
      .expect(and {
        invariant,
        sourceState == "rejected_invalid_config",
        not(sourceActorAlive),
      })

  run actorSinkBackpressureProtocolTest =
    initWith("actor_ref", "dropBuffer")
      .then(sinkSendInit)
      .then(sinkReceiveAck)
      .then(sinkSendElement)
      .then(sinkReceiveAck)
      .then(sinkReentrantAckSerialized)
      .then(sinkComplete)
      .expect(and {
        invariant,
        sinkState == "completed",
        sinkSentElems == 2,
        sinkTerminalSentCount == 1,
      })

  run actorSinkTargetTerminationTest =
    initWith("actor_ref", "dropBuffer")
      .then(sinkSendInit)
      .then(sinkTargetTerminates)
      .expect(and {
        invariant,
        sinkState == "cancelled",
        not(sinkTargetAlive),
      })

  // --- Negative-control runs ---
  run bugSinkSendBeforeInitOrAckTest =
    initWith("actor_ref", "dropBuffer")
      .then(bugSinkSendBeforeInitOrAck)
      .expect(not(sinkInitPrecedesElements) and not(sinkBackpressureAckObeyed) and not(invariant))

  run bugSourceLeakActorAfterCancelTest =
    initWith("actor_ref", "dropBuffer")
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBuffered)
      .then(bugSourceLeakActorAfterCancel)
      .expect(not(sourceTerminalStopsActorAndClearsBuf) and not(invariant))

  run bugSinkDoubleTerminalMessageTest =
    initWith("actor_ref", "dropBuffer")
      .then(sinkSendInit)
      .then(sinkComplete)
      .then(bugSinkDoubleTerminalMessage)
      .expect(not(sinkTerminalMessageAtMostOnce) and not(invariant))

  run bugSinkIgnoreTargetTerminationTest =
    initWith("actor_ref", "dropBuffer")
      .then(sinkSendInit)
      .then(sinkReceiveAck)
      .then(bugSinkIgnoreTargetTermination)
      .expect(not(sinkDeadTargetCancelsStream) and not(invariant))

  run bugReentrantDoubleSendTest =
    initWith("actor_ref", "dropBuffer")
      .then(sinkSendInit)
      .then(sinkReceiveAck)
      .then(bugReentrantDoubleSend)
      .expect(not(noReentrantDoubleSend) and not(invariant))
}
