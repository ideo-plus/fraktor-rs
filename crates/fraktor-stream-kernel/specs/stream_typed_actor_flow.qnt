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
//   1) In-flight / deferred ask replies between dispatch and completion
//   2) Unexecuted Drop after enqueue (downstream cancel / target actor stop)
//   3) Re-entrant callback invocation during reply processing
module stream_typed_actor_flow {
  // Configuration & stream lifecycle
  var parallelism: int         // must be >= 1 (ActorFlow default 2)
  var streamState: str         // "running" | "completed" | "failed_timeout" | "failed_terminated" | "failed_status_error" | "cancelled"
  var targetActorAlive: bool

  // Ask & StatusReply / Context tracking (bounded integer counters for fast Apalache)
  var inFlightAsks: int        // dispatched to target actor, reply deferred/in-flight
  var emittedCount: int
  var orderedViolated: bool
  var ctxPairingPreserved: bool
  var statusErrorUnwrapped: bool

  // Partitioned async ordering (MapAsyncPartitioned)
  var partitionOrderPreserved: bool

  // Rust-specific abnormal transitions: Drop cleanup & callback re-entry
  var droppedInFlightOnCancelOrStop: int
  var emittedAfterTerminal: bool
  var callbackDepth: int       // 0 = idle, 1 = inside callback, >1 = invalid re-entry
  var reentrantDoubleComplete: bool

  action init: bool = all {
    parallelism' = 2,
    streamState' = "running",
    targetActorAlive' = true,
    inFlightAsks' = 0,
    emittedCount' = 0,
    orderedViolated' = false,
    ctxPairingPreserved' = true,
    statusErrorUnwrapped' = false,
    partitionOrderPreserved' = true,
    droppedInFlightOnCancelOrStop' = 0,
    emittedAfterTerminal' = false,
    callbackDepth' = 0,
    reentrantDoubleComplete' = false,
  }

  // ActorFlow.scala:41-49 — dispatch ask to target typed ActorRef (respecting parallelism)
  action dispatchAsk: bool = all {
    streamState == "running",
    targetActorAlive,
    inFlightAsks < parallelism,
    emittedCount + inFlightAsks < 3,
    callbackDepth == 0,
    parallelism' = parallelism,
    streamState' = streamState,
    targetActorAlive' = targetActorAlive,
    inFlightAsks' = inFlightAsks + 1,
    emittedCount' = emittedCount,
    orderedViolated' = orderedViolated,
    ctxPairingPreserved' = ctxPairingPreserved,
    statusErrorUnwrapped' = statusErrorUnwrapped,
    partitionOrderPreserved' = partitionOrderPreserved,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = callbackDepth,
    reentrantDoubleComplete' = reentrantDoubleComplete,
  }

  // ActorFlow.scala:48,162-164,186,207 — complete in-flight ask in submission order (preserving ctx & StatusReply.Success unwrap)
  action completeAskSuccess: bool = all {
    streamState == "running",
    inFlightAsks > 0,
    callbackDepth == 0,
    parallelism' = parallelism,
    streamState' = streamState,
    targetActorAlive' = targetActorAlive,
    inFlightAsks' = inFlightAsks - 1,
    emittedCount' = emittedCount + 1,
    orderedViolated' = orderedViolated,
    ctxPairingPreserved' = ctxPairingPreserved,
    statusErrorUnwrapped' = statusErrorUnwrapped,
    partitionOrderPreserved' = partitionOrderPreserved,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    reentrantDoubleComplete' = reentrantDoubleComplete,
  }

  // ActorFlow.scala:164,208 — StatusReply.Error unwraps and fails stream
  action completeAskStatusError: bool = all {
    streamState == "running",
    inFlightAsks > 0,
    callbackDepth == 0,
    parallelism' = parallelism,
    streamState' = "failed_status_error",
    targetActorAlive' = targetActorAlive,
    inFlightAsks' = 0,
    emittedCount' = emittedCount,
    orderedViolated' = orderedViolated,
    ctxPairingPreserved' = ctxPairingPreserved,
    statusErrorUnwrapped' = true,
    partitionOrderPreserved' = partitionOrderPreserved,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop + (inFlightAsks - 1),
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    reentrantDoubleComplete' = reentrantDoubleComplete,
  }

  // ActorFlow.scala:50-53 — AskTimeoutException mapped to TimeoutException
  action askTimeoutFailure: bool = all {
    streamState == "running",
    inFlightAsks > 0,
    callbackDepth == 0,
    parallelism' = parallelism,
    streamState' = "failed_timeout",
    targetActorAlive' = targetActorAlive,
    inFlightAsks' = 0,
    emittedCount' = emittedCount,
    orderedViolated' = orderedViolated,
    ctxPairingPreserved' = ctxPairingPreserved,
    statusErrorUnwrapped' = statusErrorUnwrapped,
    partitionOrderPreserved' = partitionOrderPreserved,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop + inFlightAsks,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    reentrantDoubleComplete' = reentrantDoubleComplete,
  }

  // ActorFlow.scala:42,57-58 — watched target actor terminates -> WatchedActorTerminatedException("ask()", ref)
  // Also models Rust abnormal transition (2): in-flight asks dropped cleanly when target actor stops
  action targetActorTerminates: bool = all {
    streamState == "running",
    targetActorAlive,
    parallelism' = parallelism,
    streamState' = "failed_terminated",
    targetActorAlive' = false,
    inFlightAsks' = 0,
    emittedCount' = emittedCount,
    orderedViolated' = orderedViolated,
    ctxPairingPreserved' = ctxPairingPreserved,
    statusErrorUnwrapped' = statusErrorUnwrapped,
    partitionOrderPreserved' = partitionOrderPreserved,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop + inFlightAsks,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    reentrantDoubleComplete' = reentrantDoubleComplete,
  }

  // ActorFlow.scala:93 — upstream completes only after all in-flight asks drain
  action upstreamComplete: bool = all {
    streamState == "running",
    inFlightAsks == 0,
    callbackDepth == 0,
    parallelism' = parallelism,
    streamState' = "completed",
    targetActorAlive' = targetActorAlive,
    inFlightAsks' = 0,
    emittedCount' = emittedCount,
    orderedViolated' = orderedViolated,
    ctxPairingPreserved' = ctxPairingPreserved,
    statusErrorUnwrapped' = statusErrorUnwrapped,
    partitionOrderPreserved' = partitionOrderPreserved,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    reentrantDoubleComplete' = reentrantDoubleComplete,
  }

  // ActorFlow.scala:97 + Rust abnormal transition (2): downstream cancel drops remaining in-flight asks
  action downstreamCancel: bool = all {
    streamState == "running",
    parallelism' = parallelism,
    streamState' = "cancelled",
    targetActorAlive' = targetActorAlive,
    inFlightAsks' = 0,
    emittedCount' = emittedCount,
    orderedViolated' = orderedViolated,
    ctxPairingPreserved' = ctxPairingPreserved,
    statusErrorUnwrapped' = statusErrorUnwrapped,
    partitionOrderPreserved' = partitionOrderPreserved,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop + inFlightAsks,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    reentrantDoubleComplete' = reentrantDoubleComplete,
  }

  // Rust abnormal transition (1) & (3): late deferred reply arriving after terminal state is ignored safely
  action lateReplyIgnoredAfterTerminal: bool = all {
    streamState != "running",
    parallelism' = parallelism,
    streamState' = streamState,
    targetActorAlive' = targetActorAlive,
    inFlightAsks' = 0,
    emittedCount' = emittedCount,
    orderedViolated' = orderedViolated,
    ctxPairingPreserved' = ctxPairingPreserved,
    statusErrorUnwrapped' = statusErrorUnwrapped,
    partitionOrderPreserved' = partitionOrderPreserved,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    reentrantDoubleComplete' = reentrantDoubleComplete,
  }

  // Rust abnormal transition (3): re-entrant callback serialized via deferred queue (depth never exceeds 1)
  action reentrantReplySerialized: bool = all {
    streamState == "running",
    inFlightAsks > 0,
    callbackDepth == 0,
    parallelism' = parallelism,
    streamState' = streamState,
    targetActorAlive' = targetActorAlive,
    inFlightAsks' = inFlightAsks - 1,
    emittedCount' = emittedCount + 1,
    orderedViolated' = orderedViolated,
    ctxPairingPreserved' = ctxPairingPreserved,
    statusErrorUnwrapped' = statusErrorUnwrapped,
    partitionOrderPreserved' = partitionOrderPreserved,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 0,
    reentrantDoubleComplete' = false,
  }

  action idle: bool = all {
    parallelism' = parallelism,
    streamState' = streamState,
    targetActorAlive' = targetActorAlive,
    inFlightAsks' = inFlightAsks,
    emittedCount' = emittedCount,
    orderedViolated' = orderedViolated,
    ctxPairingPreserved' = ctxPairingPreserved,
    statusErrorUnwrapped' = statusErrorUnwrapped,
    partitionOrderPreserved' = partitionOrderPreserved,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = callbackDepth,
    reentrantDoubleComplete' = reentrantDoubleComplete,
  }

  action step: bool = any {
    dispatchAsk,
    completeAskSuccess,
    completeAskStatusError,
    askTimeoutFailure,
    targetActorTerminates,
    upstreamComplete,
    downstreamCancel,
    lateReplyIgnoredAfterTerminal,
    reentrantReplySerialized,
    idle,
  }

  // --- Invariants ---
  val parallelismPositive = parallelism >= 1
  val inFlightWithinParallelism = inFlightAsks >= 0 and inFlightAsks <= parallelism
  val submissionAndPartitionOrderPreserved = not(orderedViolated) and partitionOrderPreserved
  val contextPairingMaintained = ctxPairingPreserved
  val terminalStateHasNoInFlightOrEmission =
    (streamState != "running" implies inFlightAsks == 0) and not(emittedAfterTerminal)
  val terminatedActorStopsRunningStream =
    not(targetActorAlive) implies streamState != "running"
  val noReentrantDoubleComplete = callbackDepth <= 1 and not(reentrantDoubleComplete)

  val invariant = and {
    parallelismPositive,
    inFlightWithinParallelism,
    submissionAndPartitionOrderPreserved,
    contextPairingMaintained,
    terminalStateHasNoInFlightOrEmission,
    terminatedActorStopsRunningStream,
    noReentrantDoubleComplete,
  }

  // --- Negative-control bug actions ---
  action bugExceedParallelism: bool = all {
    streamState == "running",
    parallelism' = parallelism,
    streamState' = streamState,
    targetActorAlive' = targetActorAlive,
    inFlightAsks' = parallelism + 1,
    emittedCount' = emittedCount,
    orderedViolated' = orderedViolated,
    ctxPairingPreserved' = ctxPairingPreserved,
    statusErrorUnwrapped' = statusErrorUnwrapped,
    partitionOrderPreserved' = partitionOrderPreserved,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = callbackDepth,
    reentrantDoubleComplete' = reentrantDoubleComplete,
  }

  action bugEmitAfterCancelOrStop: bool = all {
    streamState != "running",
    parallelism' = parallelism,
    streamState' = streamState,
    targetActorAlive' = targetActorAlive,
    inFlightAsks' = inFlightAsks,
    emittedCount' = emittedCount + 1,
    orderedViolated' = orderedViolated,
    ctxPairingPreserved' = ctxPairingPreserved,
    statusErrorUnwrapped' = statusErrorUnwrapped,
    partitionOrderPreserved' = partitionOrderPreserved,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = true,
    callbackDepth' = callbackDepth,
    reentrantDoubleComplete' = reentrantDoubleComplete,
  }

  action bugIgnoreTargetTermination: bool = all {
    streamState == "running",
    targetActorAlive,
    parallelism' = parallelism,
    streamState' = "running",
    targetActorAlive' = false,
    inFlightAsks' = inFlightAsks,
    emittedCount' = emittedCount,
    orderedViolated' = orderedViolated,
    ctxPairingPreserved' = ctxPairingPreserved,
    statusErrorUnwrapped' = statusErrorUnwrapped,
    partitionOrderPreserved' = partitionOrderPreserved,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = callbackDepth,
    reentrantDoubleComplete' = reentrantDoubleComplete,
  }

  action bugSwapContextOrPartitionOrder: bool = all {
    streamState == "running",
    parallelism' = parallelism,
    streamState' = streamState,
    targetActorAlive' = targetActorAlive,
    inFlightAsks' = inFlightAsks,
    emittedCount' = emittedCount + 1,
    orderedViolated' = true,
    ctxPairingPreserved' = false,
    statusErrorUnwrapped' = statusErrorUnwrapped,
    partitionOrderPreserved' = false,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = callbackDepth,
    reentrantDoubleComplete' = reentrantDoubleComplete,
  }

  action bugReentrantDoubleComplete: bool = all {
    streamState == "running",
    inFlightAsks > 0,
    parallelism' = parallelism,
    streamState' = streamState,
    targetActorAlive' = targetActorAlive,
    inFlightAsks' = inFlightAsks - 1,
    emittedCount' = emittedCount + 2,
    orderedViolated' = orderedViolated,
    ctxPairingPreserved' = ctxPairingPreserved,
    statusErrorUnwrapped' = statusErrorUnwrapped,
    partitionOrderPreserved' = partitionOrderPreserved,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    emittedAfterTerminal' = emittedAfterTerminal,
    callbackDepth' = 2,
    reentrantDoubleComplete' = true,
  }

  action mutantStep: bool = any { step, bugExceedParallelism }

  // --- Positive witness runs ---
  run askOrderedAndCompleteTest =
    init
      .then(dispatchAsk)
      .then(dispatchAsk)
      .then(completeAskSuccess)
      .then(reentrantReplySerialized)
      .then(upstreamComplete)
      .expect(and {
        invariant,
        streamState == "completed",
        emittedCount == 2,
        inFlightAsks == 0,
      })

  run askStatusErrorAndTimeoutTest =
    init
      .then(dispatchAsk)
      .then(completeAskStatusError)
      .then(lateReplyIgnoredAfterTerminal)
      .expect(and {
        invariant,
        streamState == "failed_status_error",
        statusErrorUnwrapped,
        inFlightAsks == 0,
      })

  run askTimeoutFailsAndDropsInFlightTest =
    init
      .then(dispatchAsk)
      .then(askTimeoutFailure)
      .then(lateReplyIgnoredAfterTerminal)
      .expect(and {
        invariant,
        streamState == "failed_timeout",
        droppedInFlightOnCancelOrStop == 1,
      })

  run askTargetTerminationAndCancelDropTest =
    init
      .then(dispatchAsk)
      .then(targetActorTerminates)
      .then(lateReplyIgnoredAfterTerminal)
      .expect(and {
        invariant,
        streamState == "failed_terminated",
        not(targetActorAlive),
        droppedInFlightOnCancelOrStop == 1,
      })

  run askDownstreamCancelDropTest =
    init
      .then(dispatchAsk)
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
      .then(dispatchAsk)
      .then(downstreamCancel)
      .then(bugEmitAfterCancelOrStop)
      .expect(not(terminalStateHasNoInFlightOrEmission) and not(invariant))

  run bugIgnoreTargetTerminationTest =
    init
      .then(bugIgnoreTargetTermination)
      .expect(not(terminatedActorStopsRunningStream) and not(invariant))

  run bugSwapContextOrPartitionOrderTest =
    init
      .then(bugSwapContextOrPartitionOrder)
      .expect(not(submissionAndPartitionOrderPreserved) and not(contextPairingMaintained) and not(invariant))

  run bugReentrantDoubleCompleteTest =
    init
      .then(dispatchAsk)
      .then(bugReentrantDoubleComplete)
      .expect(not(noReentrantDoubleComplete) and not(invariant))
}
