// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of Typed Materializer lifecycle and stream-typed PubSub
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/Materializer.scala:204-290
//   - stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/PubSub.scala:29-74
//   - stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala:33-80
//   - stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/PubSubSpec.scala:27-72
//
// Includes Rust-specific abnormal transition perspectives (2026-12-10):
//   1) In-flight / deferred Topic.Subscribe registration before first publish (single-source model)
//   2) Unexecuted Drop after enqueue (owning actor stop -> abrupt termination; PubSub cancel / overflow drop)
//   3) Re-entrant callback (stream completion triggering actor stop or PubSub publish loop)
module stream_typed_materializer_pubsub {
  // Typed Materializer lifecycle
  var systemAlive: bool
  var boundActorAlive: bool
  var boundMatActive: bool
  var boundRunningStreams: int     // 0..2
  var boundStreamsAbruptlyFailed: int

  // PubSub.source & PubSub.sink state (single-source model: assumes no other subscribers on topic)
  var topicAlive: bool
  var pubSubSourceState: str       // "idle" | "subscribing" | "subscribed" | "cancelled"
  var pubSubBuffered: int          // 0..2
  var pubSubDelivered: int
  var pubSubDroppedOnCancel: int
  var pubSubDroppedOnOverflow: int // OverflowStrategy (e.g. dropHead/dropNew) when buffer is full
  var pubSubPublished: int
  var pubSubDeadLetters: int

  // Re-entry safety
  var reentrantDoubleAbrupt: bool

  action init: bool = all {
    systemAlive' = true,
    boundActorAlive' = true,
    boundMatActive' = true,
    boundRunningStreams' = 0,
    boundStreamsAbruptlyFailed' = 0,
    topicAlive' = true,
    pubSubSourceState' = "idle",
    pubSubBuffered' = 0,
    pubSubDelivered' = 0,
    pubSubDroppedOnCancel' = 0,
    pubSubDroppedOnOverflow' = 0,
    pubSubPublished' = 0,
    pubSubDeadLetters' = 0,
    reentrantDoubleAbrupt' = false,
  }

  // Materializer.scala:205-206 — materialize stream on actor-context-bound Materializer
  action materializeOnBoundActor: bool = all {
    systemAlive,
    boundActorAlive,
    boundMatActive,
    boundRunningStreams < 2,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams + 1,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // Materializer.scala:200, MaterializerForTypedSpec.scala:64-78
  // + Rust abnormal transition (2): owning actor stops -> materializer stops & bound streams fail abruptly
  action boundActorStops: bool = all {
    boundActorAlive,
    systemAlive' = systemAlive,
    boundActorAlive' = false,
    boundMatActive' = false,
    boundRunningStreams' = 0,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed + boundRunningStreams,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // Rust abnormal transition (3): re-entrant stop callback while already stopped is idempotent
  action reentrantStopIdempotent: bool = all {
    not(boundActorAlive),
    systemAlive' = systemAlive,
    boundActorAlive' = false,
    boundMatActive' = false,
    boundRunningStreams' = 0,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    reentrantDoubleAbrupt' = false,
  }

  // PubSub.scala:46-55 + Rust abnormal transition (1): materialize PubSub.source -> Topic.Subscribe in-flight
  action pubSubSourceMaterialize: bool = all {
    pubSubSourceState == "idle",
    topicAlive,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    topicAlive' = topicAlive,
    pubSubSourceState' = "subscribing",
    pubSubBuffered' = 0,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // PubSubSpec.scala:40-43 — Topic processes Topic.Subscribe(ref)
  action pubSubTopicConfirmSubscribe: bool = all {
    pubSubSourceState == "subscribing",
    topicAlive,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    topicAlive' = topicAlive,
    pubSubSourceState' = "subscribed",
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // PubSub.scala:35-38,58-73 — PubSub.sink publishes Topic.Publish(message) without backpressure from buffer.
  // If topic alive and subscribed: buffers when pubSubBuffered < 2, else drops via OverflowStrategy.
  // If topic stopped or this source not subscribed (single-source model): counted as dead letters.
  action pubSubSinkPublish: bool = all {
    pubSubPublished < 4,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' =
      if (topicAlive and pubSubSourceState == "subscribed" and pubSubBuffered < 2)
        pubSubBuffered + 1
      else
        pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' =
      if (topicAlive and pubSubSourceState == "subscribed" and pubSubBuffered >= 2)
        pubSubDroppedOnOverflow + 1
      else
        pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished + 1,
    pubSubDeadLetters' =
      if (topicAlive and pubSubSourceState == "subscribed")
        pubSubDeadLetters
      else
        pubSubDeadLetters + 1,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // PubSubSpec.scala:46 — downstream requests and receives buffered topic message
  action pubSubSourceDeliver: bool = all {
    pubSubSourceState == "subscribed",
    pubSubBuffered > 0,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered - 1,
    pubSubDelivered' = pubSubDelivered + 1,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // PubSubSpec.scala:47 + Rust abnormal transition (2): cancel drops buffered items & unsubscribes
  action pubSubSourceCancel: bool = all {
    (pubSubSourceState == "subscribing" or pubSubSourceState == "subscribed"),
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    topicAlive' = topicAlive,
    pubSubSourceState' = "cancelled",
    pubSubBuffered' = 0,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel + pubSubBuffered,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // PubSub.scala:60-61 — topic actor stops; subsequent publishes go to dead letters even when buffer is full
  action topicActorStops: bool = all {
    topicAlive,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    topicAlive' = false,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  action idle: bool = all {
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  action step: bool = any {
    materializeOnBoundActor,
    boundActorStops,
    reentrantStopIdempotent,
    pubSubSourceMaterialize,
    pubSubTopicConfirmSubscribe,
    pubSubSinkPublish,
    pubSubSourceDeliver,
    pubSubSourceCancel,
    topicActorStops,
    idle,
  }

  // --- Invariants ---
  val deadBoundActorStopsMaterializerAndStreams =
    not(boundActorAlive) implies (not(boundMatActive) and boundRunningStreams == 0)
  val pubSubBufferWithinBound = pubSubBuffered >= 0 and pubSubBuffered <= 2
  val cancelledPubSubHasEmptyBuffer =
    (pubSubSourceState == "cancelled") implies pubSubBuffered == 0
  val pubSubConservation =
    pubSubDelivered + pubSubBuffered + pubSubDroppedOnCancel + pubSubDroppedOnOverflow + pubSubDeadLetters == pubSubPublished
  val noReentrantDoubleAbrupt = not(reentrantDoubleAbrupt)

  val invariant = and {
    deadBoundActorStopsMaterializerAndStreams,
    pubSubBufferWithinBound,
    cancelledPubSubHasEmptyBuffer,
    pubSubConservation,
    noReentrantDoubleAbrupt,
  }

  // --- Negative-control bug actions ---
  action bugKeepBoundStreamsAliveAfterActorStop: bool = all {
    boundActorAlive,
    boundRunningStreams > 0,
    systemAlive' = systemAlive,
    boundActorAlive' = false,
    boundMatActive' = true,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  action bugLeakBufferOnPubSubCancel: bool = all {
    pubSubSourceState == "subscribed",
    pubSubBuffered > 0,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    topicAlive' = topicAlive,
    pubSubSourceState' = "cancelled",
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  action bugDropPublishWithoutDeadLetter: bool = all {
    not(topicAlive),
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished + 1,
    pubSubDeadLetters' = pubSubDeadLetters,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  action bugReentrantDoubleAbrupt: bool = all {
    not(boundActorAlive),
    systemAlive' = systemAlive,
    boundActorAlive' = false,
    boundMatActive' = false,
    boundRunningStreams' = 0,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed + 1,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    reentrantDoubleAbrupt' = true,
  }

  action mutantStep: bool = any { step, bugKeepBoundStreamsAliveAfterActorStop }

  // --- Positive witness runs ---
  run boundMaterializerAbruptTerminationTest =
    init
      .then(materializeOnBoundActor)
      .then(boundActorStops)
      .then(reentrantStopIdempotent)
      .expect(and {
        invariant,
        not(boundMatActive),
        boundRunningStreams == 0,
        boundStreamsAbruptlyFailed == 1,
      })

  run pubSubSourceAndSinkDeliveryTest =
    init
      .then(pubSubSourceMaterialize)
      .then(pubSubSinkPublish)
      .then(pubSubTopicConfirmSubscribe)
      .then(pubSubSinkPublish)
      .then(pubSubSourceDeliver)
      .then(pubSubSourceCancel)
      .expect(and {
        invariant,
        pubSubDeadLetters == 1,
        pubSubDelivered == 1,
        pubSubSourceState == "cancelled",
      })

  // Verifies overflow drop when buffer is full (3 publishes with bufferSize=2) and dead-letter publish after topic stop
  run pubSubOverflowAndDeadTopicTest =
    init
      .then(pubSubSourceMaterialize)
      .then(pubSubTopicConfirmSubscribe)
      .then(pubSubSinkPublish)
      .then(pubSubSinkPublish)
      .then(pubSubSinkPublish)
      .then(topicActorStops)
      .then(pubSubSinkPublish)
      .expect(and {
        invariant,
        pubSubBuffered == 2,
        pubSubDroppedOnOverflow == 1,
        pubSubDeadLetters == 1,
        pubSubPublished == 4,
      })

  run pubSubDeadTopicAndCancelDropTest =
    init
      .then(pubSubSourceMaterialize)
      .then(pubSubTopicConfirmSubscribe)
      .then(pubSubSinkPublish)
      .then(pubSubSourceCancel)
      .then(topicActorStops)
      .then(pubSubSinkPublish)
      .expect(and {
        invariant,
        pubSubDroppedOnCancel == 1,
        pubSubDeadLetters == 1,
      })

  // --- Negative-control runs ---
  run bugKeepBoundStreamsAliveAfterActorStopTest =
    init
      .then(materializeOnBoundActor)
      .then(bugKeepBoundStreamsAliveAfterActorStop)
      .expect(not(deadBoundActorStopsMaterializerAndStreams) and not(invariant))

  run bugLeakBufferOnPubSubCancelTest =
    init
      .then(pubSubSourceMaterialize)
      .then(pubSubTopicConfirmSubscribe)
      .then(pubSubSinkPublish)
      .then(bugLeakBufferOnPubSubCancel)
      .expect(not(cancelledPubSubHasEmptyBuffer) and not(invariant))

  run bugDropPublishWithoutDeadLetterTest =
    init
      .then(topicActorStops)
      .then(bugDropPublishWithoutDeadLetter)
      .expect(not(pubSubConservation) and not(invariant))

  run bugReentrantDoubleAbruptTest =
    init
      .then(materializeOnBoundActor)
      .then(boundActorStops)
      .then(bugReentrantDoubleAbrupt)
      .expect(not(noReentrantDoubleAbrupt) and not(invariant))
}
