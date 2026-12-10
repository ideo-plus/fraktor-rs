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
//   1) In-flight / deferred ask replies, slot reuse across reqIds 1..3, upstream-complete drain
//   2) Unexecuted Drop after enqueue (cancel / target actor stop / Stop-supervision failure)
//   3) Reachable re-entrant callback serialized with per-request completion counts
module stream_typed_actor_flow {
  // Configuration (parallelism in {1, 2}, orderingMode in {"actor_flow", "partitioned_unordered"})
  var parallelism: int
  var orderingMode: str        // "actor_flow" (global FIFO) | "partitioned_unordered" (per-partition FIFO)
  var supervisionMode: str     // "stop" | "resume"
  var streamState: str         // "running" | "completed" | "failed_timeout" | "failed_terminated" | "failed_status_error" | "cancelled"
  var upstreamClosed: bool     // upstream completion signal received; drains active asks before completing
  var lastErrorKind: str       // "none" | "TimeoutException" | "WatchedActorTerminatedException" | "StatusReplyError"
  var targetActorAlive: bool

  // 2 reusable physical slots holding requests 1..3 (slot1: part 1, slot2: part 1 in actor_flow or part 2 in partitioned_unordered)
  var nextReqId: int           // 1..4 (allows 3 requests total with slot reuse)
  var s1State: str             // "empty" | "in_flight" | "replied"
  var s1Id: int                // 0 when empty, else 1..3
  var s2State: str             // "empty" | "in_flight" | "replied"
  var s2Id: int                // 0 when empty, else 1..3

  // Per-request completion counts (0 or 1; >1 catches double completion)
  var comp1: int
  var comp2: int
  var comp3: int

  // Real emitted record (no synthetic boolean flags)
  var emittedCount: int        // 0..3
  var emittedAtTerminal: int   // -1 while running; frozen to emittedCount on terminal transition
  var firstEmittedId: int      // 0..3
  var firstEmittedCtx: int     // 0..3
  var secondEmittedId: int     // 0..3
  var secondEmittedCtx: int    // 0..3
  var thirdEmittedId: int      // 0..3
  var thirdEmittedCtx: int     // 0..3
  var lastPart1EmittedId: int  // 0..3 (monotonic per-partition order for partition 1)
  var part1OrderBroken: bool   // true only if a partition-1 emission has id < lastPart1EmittedId

  // Rust-specific abnormal transitions: Drop cleanup & reachable callback re-entry
  var droppedInFlightOnCancelOrStop: int
  var callbackDepth: int           // 0 = idle, 1 = inside callback
  var pendingReentrantReplies: int

  pure def countActive(st1: str, st2: str): int =
    (if (st1 != "empty") 1 else 0) + (if (st2 != "empty") 1 else 0)

  pure def partOf(mode: str, reqId: int): int =
    if (mode == "partitioned_unordered" and reqId == 2) 2 else 1

  action initWith(p: int, mode: str, sup: str): bool = all {
    parallelism' = p,
    orderingMode' = mode,
    supervisionMode' = sup,
    streamState' = "running",
    upstreamClosed' = false,
    lastErrorKind' = "none",
    targetActorAlive' = true,
    nextReqId' = 1,
    s1State' = "empty",
    s1Id' = 0,
    s2State' = "empty",
    s2Id' = 0,
    comp1' = 0,
    comp2' = 0,
    comp3' = 0,
    emittedCount' = 0,
    emittedAtTerminal' = -1,
    firstEmittedId' = 0,
    firstEmittedCtx' = 0,
    secondEmittedId' = 0,
    secondEmittedCtx' = 0,
    thirdEmittedId' = 0,
    thirdEmittedCtx' = 0,
    lastPart1EmittedId' = 0,
    part1OrderBroken' = false,
    droppedInFlightOnCancelOrStop' = 0,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  action init: bool = {
    nondet p = Set(1, 2).oneOf()
    nondet mode = Set("actor_flow", "partitioned_unordered").oneOf()
    nondet sup = Set("stop", "resume").oneOf()
    initWith(p, mode, sup)
  }

  // Dispatch next request into slot 1 (reusable once slot 1 is freed)
  action dispatchSlot1: bool = all {
    streamState == "running",
    not(upstreamClosed),
    targetActorAlive,
    callbackDepth == 0,
    s1State == "empty",
    nextReqId <= 3,
    countActive(s1State, s2State) < parallelism,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId + 1,
    s1State' = "in_flight",
    s1Id' = nextReqId,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Dispatch next request into slot 2 (reusable once slot 2 is freed)
  action dispatchSlot2: bool = all {
    streamState == "running",
    not(upstreamClosed),
    targetActorAlive,
    callbackDepth == 0,
    s2State == "empty",
    nextReqId <= 3,
    countActive(s1State, s2State) < parallelism,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId + 1,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = "in_flight",
    s2Id' = nextReqId,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Out-of-order reply for slot 2 (buffered as "replied" until eligible to emit)
  action replySlot2: bool = all {
    streamState == "running",
    s2State == "in_flight",
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = "replied",
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Rust abnormal transition (3): enter reply callback for slot 1 (callbackDepth 0 -> 1)
  action enterReplyCallbackSlot1: bool = all {
    streamState == "running",
    s1State == "in_flight",
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = "replied",
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 1,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Rust abnormal transition (3): re-entrant reply for slot 2 while callbackDepth == 1 is deferred
  action deferReentrantReplySlot2: bool = all {
    streamState == "running",
    callbackDepth == 1,
    s2State == "in_flight",
    pendingReentrantReplies == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = "replied",
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 1,
    pendingReentrantReplies' = 1,
  }

  // Exit reply callback (callbackDepth 1 -> 0) and emit slot 1 if head-eligible, freeing slot 1
  action exitReplyCallbackEmitSlot1: bool = all {
    streamState == "running",
    callbackDepth == 1,
    s1State == "replied",
    // Eligible if slot 2 is empty, or slot 1 is older than slot 2, or different partition in partitioned_unordered
    (s2State == "empty" or s1Id < s2Id or (orderingMode == "partitioned_unordered" and partOf(orderingMode, s1Id) != partOf(orderingMode, s2Id))),
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = "empty",
    s1Id' = 0,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = if (s1Id == 1) comp1 + 1 else comp1,
    comp2' = if (s1Id == 2) comp2 + 1 else comp2,
    comp3' = if (s1Id == 3) comp3 + 1 else comp3,
    emittedCount' = emittedCount + 1,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = if (emittedCount == 0) s1Id else firstEmittedId,
    firstEmittedCtx' = if (emittedCount == 0) s1Id else firstEmittedCtx,
    secondEmittedId' = if (emittedCount == 1) s1Id else secondEmittedId,
    secondEmittedCtx' = if (emittedCount == 1) s1Id else secondEmittedCtx,
    thirdEmittedId' = if (emittedCount == 2) s1Id else thirdEmittedId,
    thirdEmittedCtx' = if (emittedCount == 2) s1Id else thirdEmittedCtx,
    lastPart1EmittedId' = if (partOf(orderingMode, s1Id) == 1) s1Id else lastPart1EmittedId,
    part1OrderBroken' = if (part1OrderBroken or (partOf(orderingMode, s1Id) == 1 and s1Id < lastPart1EmittedId)) true else false,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Emit slot 2 when eligible (actor_flow: only if slot 1 empty or s2Id < s1Id; partitioned_unordered: also if different partition)
  action emitSlot2: bool = all {
    streamState == "running",
    callbackDepth == 0,
    s2State == "replied",
    (s1State == "empty" or s2Id < s1Id or (orderingMode == "partitioned_unordered" and partOf(orderingMode, s2Id) != partOf(orderingMode, s1Id))),
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = "empty",
    s2Id' = 0,
    comp1' = if (s2Id == 1) comp1 + 1 else comp1,
    comp2' = if (s2Id == 2) comp2 + 1 else comp2,
    comp3' = if (s2Id == 3) comp3 + 1 else comp3,
    emittedCount' = emittedCount + 1,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = if (emittedCount == 0) s2Id else firstEmittedId,
    firstEmittedCtx' = if (emittedCount == 0) s2Id else firstEmittedCtx,
    secondEmittedId' = if (emittedCount == 1) s2Id else secondEmittedId,
    secondEmittedCtx' = if (emittedCount == 1) s2Id else secondEmittedCtx,
    thirdEmittedId' = if (emittedCount == 2) s2Id else thirdEmittedId,
    thirdEmittedCtx' = if (emittedCount == 2) s2Id else thirdEmittedCtx,
    lastPart1EmittedId' = if (partOf(orderingMode, s2Id) == 1) s2Id else lastPart1EmittedId,
    part1OrderBroken' = if (part1OrderBroken or (partOf(orderingMode, s2Id) == 1 and s2Id < lastPart1EmittedId)) true else false,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Slot 1 StatusReply.Error (Stop fails stream; Resume skips slot 1 and frees it)
  action slot1StatusError: bool = all {
    streamState == "running",
    s1State == "in_flight",
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = if (supervisionMode == "resume") "running" else "failed_status_error",
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = "StatusReplyError",
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = "empty",
    s1Id' = 0,
    s2State' = if (supervisionMode == "resume") s2State else "empty",
    s2Id' = if (supervisionMode == "resume") s2Id else 0,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = if (supervisionMode == "resume") emittedAtTerminal else emittedCount,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = if (supervisionMode == "resume") droppedInFlightOnCancelOrStop else droppedInFlightOnCancelOrStop + countActive(s1State, s2State),
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Slot 2 StatusReply.Error (Stop fails stream; Resume skips slot 2 and frees it)
  action slot2StatusError: bool = all {
    streamState == "running",
    s2State == "in_flight",
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = if (supervisionMode == "resume") "running" else "failed_status_error",
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = "StatusReplyError",
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = if (supervisionMode == "resume") s1State else "empty",
    s1Id' = if (supervisionMode == "resume") s1Id else 0,
    s2State' = "empty",
    s2Id' = 0,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = if (supervisionMode == "resume") emittedAtTerminal else emittedCount,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = if (supervisionMode == "resume") droppedInFlightOnCancelOrStop else droppedInFlightOnCancelOrStop + countActive(s1State, s2State),
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Slot 1 AskTimeoutException -> TimeoutException (Stop fails; Resume skips)
  action slot1TimeoutFailure: bool = all {
    streamState == "running",
    s1State == "in_flight",
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = if (supervisionMode == "resume") "running" else "failed_timeout",
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = "TimeoutException",
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = "empty",
    s1Id' = 0,
    s2State' = if (supervisionMode == "resume") s2State else "empty",
    s2Id' = if (supervisionMode == "resume") s2Id else 0,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = if (supervisionMode == "resume") emittedAtTerminal else emittedCount,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = if (supervisionMode == "resume") droppedInFlightOnCancelOrStop else droppedInFlightOnCancelOrStop + countActive(s1State, s2State),
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Slot 2 AskTimeoutException -> TimeoutException (Stop fails; Resume skips)
  action slot2TimeoutFailure: bool = all {
    streamState == "running",
    s2State == "in_flight",
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = if (supervisionMode == "resume") "running" else "failed_timeout",
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = "TimeoutException",
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = if (supervisionMode == "resume") s1State else "empty",
    s1Id' = if (supervisionMode == "resume") s1Id else 0,
    s2State' = "empty",
    s2Id' = 0,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = if (supervisionMode == "resume") emittedAtTerminal else emittedCount,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = if (supervisionMode == "resume") droppedInFlightOnCancelOrStop else droppedInFlightOnCancelOrStop + countActive(s1State, s2State),
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // ActorFlow.scala:42,57-58 — watched target actor terminates
  action targetActorTerminates: bool = all {
    streamState == "running",
    targetActorAlive,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = "failed_terminated",
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = "WatchedActorTerminatedException",
    targetActorAlive' = false,
    nextReqId' = nextReqId,
    s1State' = "empty",
    s1Id' = 0,
    s2State' = "empty",
    s2Id' = 0,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedCount,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop + countActive(s1State, s2State),
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // ActorFlow.scala:93 — receive upstream completion signal (accepted even while asks are in-flight; drains before completing)
  action receiveUpstreamComplete: bool = all {
    streamState == "running",
    not(upstreamClosed),
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = if (countActive(s1State, s2State) == 0) "completed" else "running",
    upstreamClosed' = true,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = if (countActive(s1State, s2State) == 0) emittedCount else emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Complete stream once upstreamClosed and all active asks have drained
  action completeAfterDrain: bool = all {
    streamState == "running",
    upstreamClosed,
    countActive(s1State, s2State) == 0,
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = "completed",
    upstreamClosed' = true,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedCount,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // ActorFlow.scala:97 + Rust abnormal transition (2): downstream cancel drops remaining active asks
  action downstreamCancel: bool = all {
    streamState == "running",
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = "cancelled",
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = "empty",
    s1Id' = 0,
    s2State' = "empty",
    s2Id' = 0,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedCount,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop + countActive(s1State, s2State),
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Late deferred reply after terminal state is ignored (emittedCount stays equal to emittedAtTerminal)
  action lateReplyIgnoredAfterTerminal: bool = all {
    streamState != "running",
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  action idle: bool = all {
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  action step: bool = any {
    dispatchSlot1,
    dispatchSlot2,
    replySlot2,
    enterReplyCallbackSlot1,
    deferReentrantReplySlot2,
    exitReplyCallbackEmitSlot1,
    emitSlot2,
    slot1StatusError,
    slot2StatusError,
    slot1TimeoutFailure,
    slot2TimeoutFailure,
    targetActorTerminates,
    receiveUpstreamComplete,
    completeAfterDrain,
    downstreamCancel,
    lateReplyIgnoredAfterTerminal,
    idle,
  }

  // --- Invariants (computed directly from real slot/emission records) ---
  val parallelismPositive = parallelism >= 1
  val inFlightWithinParallelism =
    countActive(s1State, s2State) >= 0 and countActive(s1State, s2State) <= parallelism
  val submissionAndPartitionOrderPreserved =
    not(part1OrderBroken) and
    ((orderingMode == "actor_flow" and emittedCount >= 2) implies (firstEmittedId < secondEmittedId)) and
    ((orderingMode == "actor_flow" and emittedCount >= 3) implies (secondEmittedId < thirdEmittedId))
  val emissionRecordsCompleteAndCtxPaired =
    (comp1 + comp2 + comp3 == emittedCount) and
    ((emittedCount >= 1) implies (firstEmittedId != 0 and firstEmittedCtx == firstEmittedId)) and
    ((emittedCount >= 2) implies (secondEmittedId != 0 and secondEmittedCtx == secondEmittedId)) and
    ((emittedCount >= 3) implies (thirdEmittedId != 0 and thirdEmittedCtx == thirdEmittedId))
  val timeoutMappedToTimeoutException =
    (streamState == "failed_timeout") implies (lastErrorKind == "TimeoutException")
  val terminalStateHasNoInFlightOrEmission =
    (streamState != "running") implies (countActive(s1State, s2State) == 0 and emittedCount == emittedAtTerminal)
  val terminatedActorStopsRunningStream =
    not(targetActorAlive) implies (streamState != "running" and lastErrorKind == "WatchedActorTerminatedException")
  val noReentrantDoubleComplete =
    callbackDepth <= 1 and comp1 <= 1 and comp2 <= 1 and comp3 <= 1

  val invariant = and {
    parallelismPositive,
    inFlightWithinParallelism,
    submissionAndPartitionOrderPreserved,
    emissionRecordsCompleteAndCtxPaired,
    timeoutMappedToTimeoutException,
    terminalStateHasNoInFlightOrEmission,
    terminatedActorStopsRunningStream,
    noReentrantDoubleComplete,
  }

  // --- Negative-control bug actions (no synthetic flags; preserve fixed parallelism) ---
  // Drops parallelism guard while keeping parallelism fixed at 1
  action bugExceedParallelism: bool = all {
    streamState == "running",
    parallelism == 1,
    s1State == "in_flight",
    s2State == "empty",
    nextReqId <= 3,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId + 1,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = "in_flight",
    s2Id' = nextReqId,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Emits a real output after terminal state (caught by emittedCount == emittedAtTerminal)
  action bugEmitAfterCancelOrStop: bool = all {
    streamState != "running",
    emittedCount < 3,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1 + 1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount + 1,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = if (emittedCount == 0) 1 else firstEmittedId,
    firstEmittedCtx' = if (emittedCount == 0) 1 else firstEmittedCtx,
    secondEmittedId' = if (emittedCount == 1) 1 else secondEmittedId,
    secondEmittedCtx' = if (emittedCount == 1) 1 else secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  action bugIgnoreTargetTermination: bool = all {
    streamState == "running",
    targetActorAlive,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = "running",
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = "none",
    targetActorAlive' = false,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Emits slot 2 with swapped ctx (id=2, ctx=1) and breaks order
  action bugSwapContextOrPartitionOrder: bool = all {
    streamState == "running",
    s1State == "in_flight",
    s2State == "replied",
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = "empty",
    s2Id' = 0,
    comp1' = comp1,
    comp2' = comp2 + 1,
    comp3' = comp3,
    emittedCount' = emittedCount + 1,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = 2,
    firstEmittedCtx' = 1,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = 2,
    part1OrderBroken' = true,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Omits recording firstEmittedId on single-ask emission (caught by emissionRecordsCompleteAndCtxPaired)
  action bugOmitFirstEmittedId: bool = all {
    streamState == "running",
    s1State == "replied",
    emittedCount == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = "empty",
    s1Id' = 0,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1 + 1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = 1,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = 0,
    firstEmittedCtx' = 0,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Double-completes request 1 without any synthetic flag
  action bugReentrantDoubleComplete: bool = all {
    streamState == "running",
    comp1 == 1,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1 + 1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount + 1,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  action mutantStep: bool = any { step, bugExceedParallelism }

  // --- Positive witness runs ---
  // Verifies reachable re-entry, ordered emission, slot reuse for 3rd ask, and upstream-complete drain
  run askOrderedAndCompleteTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(dispatchSlot2)
      .then(enterReplyCallbackSlot1)
      .then(deferReentrantReplySlot2)
      .then(exitReplyCallbackEmitSlot1)
      .then(emitSlot2)
      .then(dispatchSlot1)
      .then(receiveUpstreamComplete)
      .then(enterReplyCallbackSlot1)
      .then(exitReplyCallbackEmitSlot1)
      .then(completeAfterDrain)
      .expect(and {
        invariant,
        streamState == "completed",
        emittedCount == 3,
        firstEmittedId == 1,
        secondEmittedId == 2,
        thirdEmittedId == 3,
        comp1 == 1 and comp2 == 1 and comp3 == 1,
      })

  // Verifies single ask #1 emission records firstEmittedId == 1 and firstEmittedCtx == 1
  run askSingleEmissionRecordedTest =
    initWith(1, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(receiveUpstreamComplete)
      .then(enterReplyCallbackSlot1)
      .then(exitReplyCallbackEmitSlot1)
      .then(completeAfterDrain)
      .expect(and {
        invariant,
        streamState == "completed",
        emittedCount == 1,
        firstEmittedId == 1,
        firstEmittedCtx == 1,
      })

  // Verifies MapAsyncPartitioned unordered: req #2 (part 2) may emit before req #1 (part 1), while part 1 stays FIFO
  run partitionedUnorderedDifferentPartitionTest =
    initWith(2, "partitioned_unordered", "stop")
      .then(dispatchSlot1)
      .then(dispatchSlot2)
      .then(replySlot2)
      .then(emitSlot2)
      .then(enterReplyCallbackSlot1)
      .then(exitReplyCallbackEmitSlot1)
      .then(receiveUpstreamComplete)
      .expect(and {
        invariant,
        streamState == "completed",
        firstEmittedId == 2,
        firstEmittedCtx == 2,
        secondEmittedId == 1,
        secondEmittedCtx == 1,
      })

  // Verifies Resume supervision skips failing slot 1 or slot 2 and continues
  run askResumeSupervisionContinuesTest =
    initWith(2, "actor_flow", "resume")
      .then(dispatchSlot1)
      .then(dispatchSlot2)
      .then(slot1StatusError)
      .then(slot2TimeoutFailure)
      .then(dispatchSlot1)
      .then(enterReplyCallbackSlot1)
      .then(exitReplyCallbackEmitSlot1)
      .then(receiveUpstreamComplete)
      .expect(and {
        invariant,
        streamState == "completed",
        emittedCount == 1,
        firstEmittedId == 3,
        firstEmittedCtx == 3,
      })

  run askStatusErrorAndTimeoutTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(dispatchSlot2)
      .then(slot2StatusError)
      .then(lateReplyIgnoredAfterTerminal)
      .expect(and {
        invariant,
        streamState == "failed_status_error",
        lastErrorKind == "StatusReplyError",
      })

  run askTimeoutFailsAndDropsInFlightTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(slot1TimeoutFailure)
      .then(lateReplyIgnoredAfterTerminal)
      .expect(and {
        invariant,
        streamState == "failed_timeout",
        lastErrorKind == "TimeoutException",
        droppedInFlightOnCancelOrStop == 1,
      })

  run askTargetTerminationAndCancelDropTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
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
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(downstreamCancel)
      .then(lateReplyIgnoredAfterTerminal)
      .expect(and {
        invariant,
        streamState == "cancelled",
        droppedInFlightOnCancelOrStop == 1,
      })

  // --- Negative-control runs ---
  run bugExceedParallelismTest =
    initWith(1, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(bugExceedParallelism)
      .expect(not(inFlightWithinParallelism) and not(invariant))

  run bugEmitAfterCancelOrStopTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(downstreamCancel)
      .then(bugEmitAfterCancelOrStop)
      .expect(not(terminalStateHasNoInFlightOrEmission) and not(invariant))

  run bugIgnoreTargetTerminationTest =
    initWith(2, "actor_flow", "stop")
      .then(bugIgnoreTargetTermination)
      .expect(not(terminatedActorStopsRunningStream) and not(invariant))

  run bugSwapContextOrPartitionOrderTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(dispatchSlot2)
      .then(replySlot2)
      .then(bugSwapContextOrPartitionOrder)
      .expect(not(submissionAndPartitionOrderPreserved) and not(emissionRecordsCompleteAndCtxPaired) and not(invariant))

  run bugOmitFirstEmittedIdTest =
    initWith(1, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(enterReplyCallbackSlot1)
      .then(bugOmitFirstEmittedId)
      .expect(not(emissionRecordsCompleteAndCtxPaired) and not(invariant))

  run bugReentrantDoubleCompleteTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(enterReplyCallbackSlot1)
      .then(exitReplyCallbackEmitSlot1)
      .then(bugReentrantDoubleComplete)
      .expect(not(noReentrantDoubleComplete) and not(invariant))
}
