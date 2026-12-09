// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of Future/Lazy Source/Flow/Sink,
// Unfold/UnfoldAsync/UnfoldResourceSource/UnfoldResourceSourceAsync,
// MapWithResource, and AggregateWithBoundary
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:317-441
//   - stream/src/main/scala/org/apache/pekko/stream/impl/LazySource.scala:31-101
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FutureFlow.scala:76-161
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:510-773
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Unfold.scala:33-128
//   - stream/src/main/scala/org/apache/pekko/stream/impl/UnfoldResourceSource.scala:30-103
//   - stream/src/main/scala/org/apache/pekko/stream/impl/UnfoldResourceSourceAsync.scala:34-165
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/AggregateWithBoundary.scala:30-182
module lazy_future_unfold {
  // Lazy stage phase: 0 = Idle, 1 = Running, 2 = Completed, 3 = NeverMaterialized
  var lazyPhase: int
  var triggerReceived: bool
  var factoryCalls: int
  var eagerMaterialized: bool

  // Resource lifecycle: 0 = NotCreated, 1 = Open, 2 = ReadingAsync, 3 = Closed
  var resPhase: int
  var closeCalls: int
  var closedWhileReading: bool
  var closedWithoutCreate: bool
  var closeElemEmitted: bool

  // AggregateWithBoundary
  var boundaryFlushes: int

  action init: bool = all {
    lazyPhase' = 0,
    triggerReceived' = false,
    factoryCalls' = 0,
    eagerMaterialized' = false,
    resPhase' = 0,
    closeCalls' = 0,
    closedWhileReading' = false,
    closedWithoutCreate' = false,
    closeElemEmitted' = false,
    boundaryFlushes' = 0,
  }

  // LazySource.scala:53, FutureFlow.scala:76, Sinks.scala:510 — first pull/element triggers factory
  action triggerLazyCreate: bool = all {
    lazyPhase == 0,
    lazyPhase' = 1,
    triggerReceived' = true,
    factoryCalls' = factoryCalls + 1,
    eagerMaterialized' = eagerMaterialized,
    resPhase' = resPhase,
    closeCalls' = closeCalls,
    closedWhileReading' = closedWhileReading,
    closedWithoutCreate' = closedWithoutCreate,
    closeElemEmitted' = closeElemEmitted,
    boundaryFlushes' = boundaryFlushes,
  }

  // LazySource.scala:48,92 — cancel/empty finish before trigger fails mat with NeverMaterializedException
  action cancelBeforeLazyTrigger: bool = all {
    lazyPhase == 0,
    lazyPhase' = 3,
    triggerReceived' = triggerReceived,
    factoryCalls' = factoryCalls,
    eagerMaterialized' = eagerMaterialized,
    resPhase' = resPhase,
    closeCalls' = closeCalls,
    closedWhileReading' = closedWhileReading,
    closedWithoutCreate' = closedWithoutCreate,
    closeElemEmitted' = closeElemEmitted,
    boundaryFlushes' = boundaryFlushes,
  }

  // Sinks.scala:655-773 — EagerFutureSink materializes even without element
  action eagerFutureSinkResolve: bool = all {
    not(eagerMaterialized),
    lazyPhase' = lazyPhase,
    triggerReceived' = triggerReceived,
    factoryCalls' = factoryCalls,
    eagerMaterialized' = true,
    resPhase' = resPhase,
    closeCalls' = closeCalls,
    closedWhileReading' = closedWhileReading,
    closedWithoutCreate' = closedWithoutCreate,
    closeElemEmitted' = closeElemEmitted,
    boundaryFlushes' = boundaryFlushes,
  }

  // UnfoldResourceSource.scala:52, UnfoldResourceSourceAsync.scala:103
  action resourceCreate: bool = all {
    resPhase == 0,
    lazyPhase' = lazyPhase,
    triggerReceived' = triggerReceived,
    factoryCalls' = factoryCalls,
    eagerMaterialized' = eagerMaterialized,
    resPhase' = 1,
    closeCalls' = closeCalls,
    closedWhileReading' = closedWhileReading,
    closedWithoutCreate' = closedWithoutCreate,
    closeElemEmitted' = closeElemEmitted,
    boundaryFlushes' = boundaryFlushes,
  }

  action resourceStartAsyncRead: bool = all {
    resPhase == 1,
    lazyPhase' = lazyPhase,
    triggerReceived' = triggerReceived,
    factoryCalls' = factoryCalls,
    eagerMaterialized' = eagerMaterialized,
    resPhase' = 2,
    closeCalls' = closeCalls,
    closedWhileReading' = closedWhileReading,
    closedWithoutCreate' = closedWithoutCreate,
    closeElemEmitted' = closeElemEmitted,
    boundaryFlushes' = boundaryFlushes,
  }

  action resourceFinishAsyncRead: bool = all {
    resPhase == 2,
    lazyPhase' = lazyPhase,
    triggerReceived' = triggerReceived,
    factoryCalls' = factoryCalls,
    eagerMaterialized' = eagerMaterialized,
    resPhase' = 1,
    closeCalls' = closeCalls,
    closedWhileReading' = closedWhileReading,
    closedWithoutCreate' = closedWithoutCreate,
    closeElemEmitted' = closeElemEmitted,
    boundaryFlushes' = boundaryFlushes,
  }

  action resourceClose: bool = all {
    resPhase == 1,
    lazyPhase' = lazyPhase,
    triggerReceived' = triggerReceived,
    factoryCalls' = factoryCalls,
    eagerMaterialized' = eagerMaterialized,
    resPhase' = 3,
    closeCalls' = closeCalls + 1,
    closedWhileReading' = closedWhileReading,
    closedWithoutCreate' = closedWithoutCreate,
    closeElemEmitted' = true,
    boundaryFlushes' = boundaryFlushes,
  }

  // AggregateWithBoundary.scala:30-182
  action aggregateFlushBoundary: bool = all {
    boundaryFlushes < 2,
    lazyPhase' = lazyPhase,
    triggerReceived' = triggerReceived,
    factoryCalls' = factoryCalls,
    eagerMaterialized' = eagerMaterialized,
    resPhase' = resPhase,
    closeCalls' = closeCalls,
    closedWhileReading' = closedWhileReading,
    closedWithoutCreate' = closedWithoutCreate,
    closeElemEmitted' = closeElemEmitted,
    boundaryFlushes' = boundaryFlushes + 1,
  }

  action completeLazyStage: bool = all {
    lazyPhase == 1,
    lazyPhase' = 2,
    triggerReceived' = triggerReceived,
    factoryCalls' = factoryCalls,
    eagerMaterialized' = eagerMaterialized,
    resPhase' = resPhase,
    closeCalls' = closeCalls,
    closedWhileReading' = closedWhileReading,
    closedWithoutCreate' = closedWithoutCreate,
    closeElemEmitted' = closeElemEmitted,
    boundaryFlushes' = boundaryFlushes,
  }

  action idle: bool = all {
    lazyPhase' = lazyPhase,
    triggerReceived' = triggerReceived,
    factoryCalls' = factoryCalls,
    eagerMaterialized' = eagerMaterialized,
    resPhase' = resPhase,
    closeCalls' = closeCalls,
    closedWhileReading' = closedWhileReading,
    closedWithoutCreate' = closedWithoutCreate,
    closeElemEmitted' = closeElemEmitted,
    boundaryFlushes' = boundaryFlushes,
  }

  action step: bool = any {
    triggerLazyCreate,
    cancelBeforeLazyTrigger,
    eagerFutureSinkResolve,
    resourceCreate,
    resourceStartAsyncRead,
    resourceFinishAsyncRead,
    resourceClose,
    aggregateFlushBoundary,
    completeLazyStage,
    idle,
  }

  // --- Invariants ---
  val factoryNeverCalledBeforeTrigger = (factoryCalls > 0) implies triggerReceived
  val neverMatHasZeroFactoryCalls = (lazyPhase == 3) implies (factoryCalls == 0)
  val closeAtMostOnce = closeCalls <= 1
  val noCloseWhileAsyncReadPending = not(closedWhileReading)
  val noCloseWithoutCreate = not(closedWithoutCreate)

  val invariant = and {
    factoryNeverCalledBeforeTrigger,
    neverMatHasZeroFactoryCalls,
    closeAtMostOnce,
    noCloseWhileAsyncReadPending,
    noCloseWithoutCreate,
  }

  // --- Negative-control bug actions ---
  action bugEagerCreateInLazySource: bool = all {
    lazyPhase == 0,
    not(triggerReceived),
    lazyPhase' = 1,
    triggerReceived' = false,
    factoryCalls' = factoryCalls + 1,
    eagerMaterialized' = eagerMaterialized,
    resPhase' = resPhase,
    closeCalls' = closeCalls,
    closedWhileReading' = closedWhileReading,
    closedWithoutCreate' = closedWithoutCreate,
    closeElemEmitted' = closeElemEmitted,
    boundaryFlushes' = boundaryFlushes,
  }

  action bugFactoryCalledAfterNeverMat: bool = all {
    lazyPhase == 3,
    lazyPhase' = 3,
    triggerReceived' = true,
    factoryCalls' = 1,
    eagerMaterialized' = eagerMaterialized,
    resPhase' = resPhase,
    closeCalls' = closeCalls,
    closedWhileReading' = closedWhileReading,
    closedWithoutCreate' = closedWithoutCreate,
    closeElemEmitted' = closeElemEmitted,
    boundaryFlushes' = boundaryFlushes,
  }

  action bugDoubleCloseResource: bool = all {
    resPhase == 3,
    lazyPhase' = lazyPhase,
    triggerReceived' = triggerReceived,
    factoryCalls' = factoryCalls,
    eagerMaterialized' = eagerMaterialized,
    resPhase' = 3,
    closeCalls' = closeCalls + 1,
    closedWhileReading' = closedWhileReading,
    closedWithoutCreate' = closedWithoutCreate,
    closeElemEmitted' = closeElemEmitted,
    boundaryFlushes' = boundaryFlushes,
  }

  action bugCloseDuringPendingRead: bool = all {
    resPhase == 2,
    lazyPhase' = lazyPhase,
    triggerReceived' = triggerReceived,
    factoryCalls' = factoryCalls,
    eagerMaterialized' = eagerMaterialized,
    resPhase' = 3,
    closeCalls' = closeCalls + 1,
    closedWhileReading' = true,
    closedWithoutCreate' = closedWithoutCreate,
    closeElemEmitted' = closeElemEmitted,
    boundaryFlushes' = boundaryFlushes,
  }

  action bugCloseWithoutCreate: bool = all {
    resPhase == 0,
    lazyPhase' = lazyPhase,
    triggerReceived' = triggerReceived,
    factoryCalls' = factoryCalls,
    eagerMaterialized' = eagerMaterialized,
    resPhase' = 3,
    closeCalls' = closeCalls + 1,
    closedWhileReading' = closedWhileReading,
    closedWithoutCreate' = true,
    closeElemEmitted' = closeElemEmitted,
    boundaryFlushes' = boundaryFlushes,
  }

  action mutantStep: bool = any { step, bugEagerCreateInLazySource }

  // --- Positive witness runs ---
  run lazyTriggerAndResourceLifecycleTest =
    init
      .then(triggerLazyCreate)
      .then(eagerFutureSinkResolve)
      .then(resourceCreate)
      .then(resourceStartAsyncRead)
      .then(resourceFinishAsyncRead)
      .then(resourceClose)
      .then(aggregateFlushBoundary)
      .then(completeLazyStage)
      .expect(and {
        invariant,
        lazyPhase == 2,
        factoryCalls == 1,
        closeCalls == 1,
        eagerMaterialized,
        closeElemEmitted,
        boundaryFlushes == 1,
      })

  run lazyCancelBeforeTriggerTest =
    init
      .then(cancelBeforeLazyTrigger)
      .expect(and {
        invariant,
        lazyPhase == 3,
        factoryCalls == 0,
      })

  // --- Negative-control runs ---
  run bugEagerCreateInLazySourceTest =
    init
      .then(bugEagerCreateInLazySource)
      .expect(not(factoryNeverCalledBeforeTrigger) and not(invariant))

  run bugFactoryCalledAfterNeverMatTest =
    init
      .then(cancelBeforeLazyTrigger)
      .then(bugFactoryCalledAfterNeverMat)
      .expect(not(neverMatHasZeroFactoryCalls) and not(invariant))

  run bugDoubleCloseResourceTest =
    init
      .then(resourceCreate)
      .then(resourceClose)
      .then(bugDoubleCloseResource)
      .expect(not(closeAtMostOnce) and not(invariant))

  run bugCloseDuringPendingReadTest =
    init
      .then(resourceCreate)
      .then(resourceStartAsyncRead)
      .then(bugCloseDuringPendingRead)
      .expect(not(noCloseWhileAsyncReadPending) and not(invariant))

  run bugCloseWithoutCreateTest =
    init
      .then(bugCloseWithoutCreate)
      .expect(not(noCloseWithoutCreate) and not(invariant))
}
