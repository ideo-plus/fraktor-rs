// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of stream-typed ActorFlow and MapAsyncPartitioned
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorFlow.scala:31-214
//   - stream/src/main/scala/org/apache/pekko/stream/MapAsyncPartitioned.scala:39-244
//   - stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala:45-212
//   - stream-typed-tests/src/test/scala/org/apache/pekko/stream/MapAsyncPartitionedSpec.scala:103-520
//
// Includes Rust-specific abnormal transition perspectives (2026-12-10):
//   1) In-flight / deferred ask replies (including out-of-order completion & ordered emission)
//   2) Unexecuted Drop after enqueue (downstream cancel / target actor stop / timeout)
//   3) Reachable re-entrant callback invocation serialized with per-slot completion counts
module stream_typed_actor_flow {
  // Configuration & stream lifecycle
  var parallelism: int         // must be >= 1 (ActorFlow default 2)
  var supervisionMode: str     // "stop" | "resume"
  var streamState: str         // "running" | "completed" | "failed_timeout" | "failed_terminated" | "failed_status_error" | "cancelled"
  var lastErrorKind: str       // "none" | "TimeoutException" | "WatchedActorTerminatedException" | "StatusReplyError"
  var targetActorAlive: bool

  // Bounded 2-slot ask tracker (slot 1: id=1, ctx=1; slot 2: id=2, ctx=2)
  // Slot state: "empty" | "in_flight" | "replied" | "emitted" | "skipped" | "dropped"
  var slot1State: str
  var slot2State: str
  var slot1Completions: int
  var slot2Completions: int
  var firstEmittedId: int      // 0 = none, 1 or 2
  var firstEmittedCtx: int     // 0 = none, 1 or 2
  var secondEmittedId: int     // 0 = none, 1 or 2
  var secondEmittedCtx: int    // 0 = none, 1 or 2

  // Rust-specific abnormal transitions: Drop cleanup & reachable callback re-entry
  var droppedInFlightOnCancelOrStop: int
  var emittedAfterTerminal: bool
  var callbackDepth: int           // 0 = idle, 1 = inside callback, >1 = invalid re-entry
  var pendingReentrantReplies: int // deferred while callbackDepth == 1

  pure def countInFlight(s1: str, s2: str): int =
    (if (s1 == "in_flight") 1 else 0) + (if (s2 == "in_flight") 1 else 0)

  pure def countActive(s1: str, s2: str): int =
    (if (s1 == "in_flight" or s1 == "replied") 1 else 0) +
    (if (s2 == "in_flight" or s2 == "replied") 1 else 0)

  action init: bool = all {
    parallelism' = 2,
    supervisionMode' = "stop",
    streamState' = "running",
    lastErrorKind' = "none",
    targetActorAlive' = true,
    slot1State' = "empty",
    slot2State' = "empty",
    slot1Completions' = 0,
    slot2Completions' = 0,
    firstEmittedId' = 0,
    firstEmittedCtx' = 0,
    secondEmittedId' = 0,
    secondEmittedCtx' = 0,
    droppedInFlightOnCancelOrStop' = 0,
    emittedAfterTerminal' = false,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // ActorFlow.scala:87 — switch SupervisionStrategy to Resume (before failures)
  action enableResumeSupervision: bool = all {
    streamState == "running",
    supervisionMode == "stop",
    slot1State == "empty",
    slot2State == "empty",
    parallelism' = parallelism,
    supervisionMode' = "resume",
    streamState' = streamState,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = slot1State,
    slot2State' = slot2State,
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // ActorFlow.scala:41-49 — dispatch ask #1 (id=1, ctx=1)
  action dispatchAsk1: bool = all {
    streamState == "running",
    targetActorAlive,
    slot1State == "empty",
    countActive(slot1State, slot2State) < parallelism,
    callbackDepth == 0,
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = "in_flight",
    slot2State' = slot2State,
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // ActorFlow.scala:41-49 — dispatch ask #2 (id=2, ctx=2) after ask #1
  action dispatchAsk2: bool = all {
    streamState == "running",
    targetActorAlive,
    slot1State != "empty",
    slot2State == "empty",
    countActive(slot1State, slot2State) < parallelism,
    callbackDepth == 0,
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = slot1State,
    slot2State' = "in_flight",
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Out-of-order reply: ask #2 may reply before ask #1, buffered as "replied" (not yet emitted)
  action replyAsk2BeforeAsk1: bool = all {
    streamState == "running",
    slot2State == "in_flight",
    callbackDepth == 0,
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = slot1State,
    slot2State' = "replied",
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Rust abnormal transition (3): enter reply callback for ask #1 (callbackDepth 0 -> 1)
  action enterReplyCallbackAsk1: bool = all {
    streamState == "running",
    slot1State == "in_flight",
    callbackDepth == 0,
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = "replied",
    slot2State' = slot2State,
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 1,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Rust abnormal transition (3): re-entrant reply notification arriving while callbackDepth == 1 is deferred
  action deferReentrantReplyAsk2: bool = all {
    streamState == "running",
    callbackDepth == 1,
    slot2State == "in_flight",
    pendingReentrantReplies == 0,
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = slot1State,
    slot2State' = "replied",
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 1,
    pendingReentrantReplies' = 1,
  }

  // Rust abnormal transition (3): exit reply callback (callbackDepth 1 -> 0) and emit head ask #1 in order
  action exitReplyCallbackEmitAsk1: bool = all {
    streamState == "running",
    callbackDepth == 1,
    slot1State == "replied",
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = "emitted",
    slot2State' = slot2State,
    slot1Completions' = slot1Completions + 1,
    slot2Completions' = slot2Completions,
    firstEmittedId' = 1,
    firstEmittedCtx' = 1,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // ActorFlow.scala:89,186 — emit ask #2 only after ask #1 is emitted or skipped (submission order + ctx pairing)
  action emitAsk2InOrder: bool = all {
    streamState == "running",
    callbackDepth == 0,
    (slot1State == "emitted" or slot1State == "skipped"),
    slot2State == "replied",
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = slot1State,
    slot2State' = "emitted",
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions + 1,
    firstEmittedId' = if (slot1State == "skipped") 2 else firstEmittedId,
    firstEmittedCtx' = if (slot1State == "skipped") 2 else firstEmittedCtx,
    secondEmittedId' = if (slot1State == "skipped") secondEmittedId else 2,
    secondEmittedCtx' = if (slot1State == "skipped") secondEmittedCtx else 2,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // ActorFlow.scala:87,164,208 — StatusReply.Error: Stop fails stream, Resume skips failing element
  action completeAsk1StatusError: bool = all {
    streamState == "running",
    slot1State == "in_flight",
    callbackDepth == 0,
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = if (supervisionMode == "resume") "running" else "failed_status_error",
    lastErrorKind' = "StatusReplyError",
    targetActorAlive' = targetActorAlive,
    slot1State' = if (supervisionMode == "resume") "skipped" else "dropped",
    slot2State' = if (supervisionMode == "resume") slot2State else (if (slot2State == "in_flight" or slot2State == "replied") "dropped" else slot2State),
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = if (supervisionMode == "resume") droppedInFlightOnCancelOrStop else droppedInFlightOnCancelOrStop + countActive(slot1State, slot2State),
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // ActorFlow.scala:50-53,87 — AskTimeoutException mapped to TimeoutException (Stop fails, Resume skips)
  action ask1TimeoutFailure: bool = all {
    streamState == "running",
    slot1State == "in_flight",
    callbackDepth == 0,
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = if (supervisionMode == "resume") "running" else "failed_timeout",
    lastErrorKind' = "TimeoutException",
    targetActorAlive' = targetActorAlive,
    slot1State' = if (supervisionMode == "resume") "skipped" else "dropped",
    slot2State' = if (supervisionMode == "resume") slot2State else (if (slot2State == "in_flight" or slot2State == "replied") "dropped" else slot2State),
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = if (supervisionMode == "resume") droppedInFlightOnCancelOrStop else droppedInFlightOnCancelOrStop + countActive(slot1State, slot2State),
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // ActorFlow.scala:42,57-58 — watched target actor terminates -> WatchedActorTerminatedException("ask()", ref)
  action targetActorTerminates: bool = all {
    streamState == "running",
    targetActorAlive,
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = "failed_terminated",
    lastErrorKind' = "WatchedActorTerminatedException",
    targetActorAlive' = false,
    slot1State' = if (slot1State == "in_flight" or slot1State == "replied") "dropped" else slot1State,
    slot2State' = if (slot2State == "in_flight" or slot2State == "replied") "dropped" else slot2State,
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop + countActive(slot1State, slot2State),
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // ActorFlow.scala:93 — upstream completes only after all active asks drain
  action upstreamComplete: bool = all {
    streamState == "running",
    countActive(slot1State, slot2State) == 0,
    callbackDepth == 0,
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = "completed",
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = slot1State,
    slot2State' = slot2State,
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // ActorFlow.scala:97 + Rust abnormal transition (2): downstream cancel drops remaining in-flight asks
  action downstreamCancel: bool = all {
    streamState == "running",
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = "cancelled",
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = if (slot1State == "in_flight" or slot1State == "replied") "dropped" else slot1State,
    slot2State' = if (slot2State == "in_flight" or slot2State == "replied") "dropped" else slot2State,
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop + countActive(slot1State, slot2State),
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Rust abnormal transition (1): late deferred reply arriving after terminal state is ignored safely
  action lateReplyIgnoredAfterTerminal: bool = all {
    streamState != "running",
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = slot1State,
    slot2State' = slot2State,
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  action idle: bool = all {
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = slot1State,
    slot2State' = slot2State,
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  action step: bool = any {
    enableResumeSupervision,
    dispatchAsk1,
    dispatchAsk2,
    replyAsk2BeforeAsk1,
    enterReplyCallbackAsk1,
    deferReentrantReplyAsk2,
    exitReplyCallbackEmitAsk1,
    emitAsk2InOrder,
    completeAsk1StatusError,
    ask1TimeoutFailure,
    targetActorTerminates,
    upstreamComplete,
    downstreamCancel,
    lateReplyIgnoredAfterTerminal,
    idle,
  }

  // --- Invariants (computed directly from slot/emitted state, not synthetic flags) ---
  val parallelismPositive = parallelism >= 1
  val inFlightWithinParallelism =
    countActive(slot1State, slot2State) >= 0 and countActive(slot1State, slot2State) <= parallelism
  val submissionAndPartitionOrderPreserved =
    ((firstEmittedId == 2) implies (slot1State == "skipped")) and
    ((secondEmittedId != 0) implies (firstEmittedId == 1 and secondEmittedId == 2))
  val contextPairingMaintained =
    (firstEmittedId == 0 or firstEmittedCtx == firstEmittedId) and
    (secondEmittedId == 0 or secondEmittedCtx == secondEmittedId)
  val timeoutMappedToTimeoutException =
    (streamState == "failed_timeout") implies (lastErrorKind == "TimeoutException")
  val terminalStateHasNoInFlightOrEmission =
    (streamState != "running" implies countActive(slot1State, slot2State) == 0) and not(emittedAfterTerminal)
  val terminatedActorStopsRunningStream =
    not(targetActorAlive) implies (streamState != "running" and lastErrorKind == "WatchedActorTerminatedException")
  val noReentrantDoubleComplete =
    callbackDepth <= 1 and slot1Completions <= 1 and slot2Completions <= 1

  val invariant = and {
    parallelismPositive,
    inFlightWithinParallelism,
    submissionAndPartitionOrderPreserved,
    contextPairingMaintained,
    timeoutMappedToTimeoutException,
    terminalStateHasNoInFlightOrEmission,
    terminatedActorStopsRunningStream,
    noReentrantDoubleComplete,
  }

  // --- Negative-control bug actions ---
  action bugExceedParallelism: bool = all {
    streamState == "running",
    parallelism' = 1,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = "in_flight",
    slot2State' = "in_flight",
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  action bugEmitAfterCancelOrStop: bool = all {
    streamState != "running",
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = slot1State,
    slot2State' = slot2State,
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = true,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  action bugIgnoreTargetTermination: bool = all {
    streamState == "running",
    targetActorAlive,
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = "running",
    lastErrorKind' = "none",
    targetActorAlive' = false,
    slot1State' = slot1State,
    slot2State' = slot2State,
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Emits ask #2 before ask #1 while ask #1 is still in_flight, and swaps ctx=1 onto id=2
  action bugSwapContextOrPartitionOrder: bool = all {
    streamState == "running",
    slot1State == "in_flight",
    slot2State == "replied",
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = slot1State,
    slot2State' = "emitted",
    slot1Completions' = slot1Completions,
    slot2Completions' = slot2Completions + 1,
    firstEmittedId' = 2,
    firstEmittedCtx' = 1,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Double-completes slot1 without setting any synthetic flag
  action bugReentrantDoubleComplete: bool = all {
    streamState == "running",
    slot1State == "emitted",
    parallelism' = parallelism,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    slot1State' = "emitted",
    slot2State' = slot2State,
    slot1Completions' = slot1Completions + 1,
    slot2Completions' = slot2Completions,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  action mutantStep: bool = any { step, bugExceedParallelism }

  // --- Positive witness runs ---
  // Verifies out-of-order reply, reachable re-entry (callbackDepth 0 -> 1 -> 0), ordered emission & ctx pairing
  run askOrderedAndCompleteTest =
    init
      .then(dispatchAsk1)
      .then(dispatchAsk2)
      .then(enterReplyCallbackAsk1)
      .then(deferReentrantReplyAsk2)
      .then(exitReplyCallbackEmitAsk1)
      .then(emitAsk2InOrder)
      .then(upstreamComplete)
      .expect(and {
        invariant,
        streamState == "completed",
        firstEmittedId == 1,
        firstEmittedCtx == 1,
        secondEmittedId == 2,
        secondEmittedCtx == 2,
        slot1Completions == 1,
        slot2Completions == 1,
      })

  run askResumeSupervisionContinuesTest =
    init
      .then(enableResumeSupervision)
      .then(dispatchAsk1)
      .then(dispatchAsk2)
      .then(completeAsk1StatusError)
      .then(replyAsk2BeforeAsk1)
      .then(emitAsk2InOrder)
      .then(upstreamComplete)
      .expect(and {
        invariant,
        streamState == "completed",
        firstEmittedId == 2,
        firstEmittedCtx == 2,
      })

  run askStatusErrorAndTimeoutTest =
    init
      .then(dispatchAsk1)
      .then(completeAsk1StatusError)
      .then(lateReplyIgnoredAfterTerminal)
      .expect(and {
        invariant,
        streamState == "failed_status_error",
        lastErrorKind == "StatusReplyError",
      })

  run askTimeoutFailsAndDropsInFlightTest =
    init
      .then(dispatchAsk1)
      .then(ask1TimeoutFailure)
      .then(lateReplyIgnoredAfterTerminal)
      .expect(and {
        invariant,
        streamState == "failed_timeout",
        lastErrorKind == "TimeoutException",
        droppedInFlightOnCancelOrStop == 1,
      })

  run askTargetTerminationAndCancelDropTest =
    init
      .then(dispatchAsk1)
      .then(targetActorTerminates)
      .then(lateReplyIgnoredAfterTerminal)
      .expect(and {
        invariant,
        streamState == "failed_terminated",
        lastErrorKind == "WatchedActorTerminatedException",
        not(targetActorAlive),
        droppedInFlightOnCancelOrStop == 1,
      })

  run askDownstreamCancelDropTest =
    init
      .then(dispatchAsk1)
      .then(downstreamCancel)
      .then(lateReplyIgnoredAfterTerminal)
      .expect(and {
        invariant,
        streamState == "cancelled",
        droppedInFlightOnCancelOrStop == 1,
      })

  // --- Negative-control runs ---
  run bugExceedParallelismTest =
    init
      .then(bugExceedParallelism)
      .expect(not(inFlightWithinParallelism) and not(invariant))

  run bugEmitAfterCancelOrStopTest =
    init
      .then(dispatchAsk1)
      .then(downstreamCancel)
      .then(bugEmitAfterCancelOrStop)
      .expect(not(terminalStateHasNoInFlightOrEmission) and not(invariant))

  run bugIgnoreTargetTerminationTest =
    init
      .then(bugIgnoreTargetTermination)
      .expect(not(terminatedActorStopsRunningStream) and not(invariant))

  run bugSwapContextOrPartitionOrderTest =
    init
      .then(dispatchAsk1)
      .then(dispatchAsk2)
      .then(replyAsk2BeforeAsk1)
      .then(bugSwapContextOrPartitionOrder)
      .expect(not(submissionAndPartitionOrderPreserved) and not(contextPairingMaintained) and not(invariant))

  run bugReentrantDoubleCompleteTest =
    init
      .then(dispatchAsk1)
      .then(enterReplyCallbackAsk1)
      .then(exitReplyCallbackEmitAsk1)
      .then(bugReentrantDoubleComplete)
      .expect(not(noReentrantDoubleComplete) and not(invariant))
}
