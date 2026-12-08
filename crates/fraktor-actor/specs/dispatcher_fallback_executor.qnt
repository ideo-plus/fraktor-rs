// SPDX-License-Identifier: Apache-2.0
// Lazy fallback executor allocation and per-dispatcher executor parameter
// overrides for config-only dispatchers and deployment `pool-dispatcher`
// sections (#1753, #1754, #2025;
// crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs,
// `SharedTables::resolve_dispatcher_id_in`, `build_placed_mailbox`,
// `ensure_fallback_pool`).
//
// In Pekko v2.0.0 (`Dispatchers.scala:157, 182-183, 218-232`), any configured
// dispatcher without an explicit `executor` inherits `defaultDispatcherConfig`
// and lazily gets its own `<system>-<dispatcher-id>` pool on first use. A
// deployment section with `pool_dispatcher_given = true` or
// `pool_dispatcher = Some(...)` configures
// `pekko.actor.deployment.<path>.pool-dispatcher`, applying its own executor
// parallelism and throughput before falling back to the default dispatcher.
//
// Before #1753, a config-only dispatcher (such as `myapp.balancing-dispatcher`)
// received no slot (`balancingSlot = 0`) and fell back to the manual queue.
// Before #1754, a deployment `pool-dispatcher` failed lookup (`lastLookupOk = false`).
// Before #2025, a deployment `pool-dispatcher` ignored its own parallelism (3)
// and throughput (11) and inherited the default dispatcher's (1, 5).
module dispatcher_fallback_executor {
  var defaultHasPool: bool
  var balancingConfigured: bool
  var poolDispatcherGiven: bool
  var balancingSlot: int
  var poolDispSlot: int
  var balancingParallelism: int
  var balancingThroughput: int
  var poolDispParallelism: int
  var poolDispThroughput: int
  var nextSlot: int
  var lastLookupOk: bool
  var lastPoolSlot: int

  action init = all {
    defaultHasPool' = true,
    balancingConfigured' = true,
    poolDispatcherGiven' = true,
    balancingSlot' = 0,
    poolDispSlot' = 0,
    balancingParallelism' = 0,
    balancingThroughput' = 0,
    poolDispParallelism' = 0,
    poolDispThroughput' = 0,
    nextSlot' = 2,
    lastLookupOk' = true,
    lastPoolSlot' = 0,
  }

  // Spawning an actor on a config-only balancing dispatcher with no overrides
  // lazily allocates a dedicated pool slot inheriting default parallelism (1)
  // and throughput (5) and caches it (#1753, #2025).
  action spawnBalancing = all {
    balancingConfigured,
    nextSlot <= 4,
    defaultHasPool' = defaultHasPool,
    balancingConfigured' = balancingConfigured,
    poolDispatcherGiven' = poolDispatcherGiven,
    poolDispSlot' = poolDispSlot,
    poolDispParallelism' = poolDispParallelism,
    poolDispThroughput' = poolDispThroughput,
    lastLookupOk' = true,
    if (balancingSlot == 0 and defaultHasPool) all {
      balancingSlot' = nextSlot,
      balancingParallelism' = 1,
      balancingThroughput' = 5,
      nextSlot' = nextSlot + 1,
      lastPoolSlot' = nextSlot,
    } else all {
      balancingSlot' = balancingSlot,
      balancingParallelism' = balancingParallelism,
      balancingThroughput' = balancingThroughput,
      nextSlot' = nextSlot,
      lastPoolSlot' = balancingSlot,
    },
  }

  // Spawning a routee on a deployment `pool-dispatcher` resolves it from the
  // deployment section and lazily allocates a dedicated pool slot using its
  // own parallelism (3) and throughput (11) before default fallback (#1754, #2025).
  action spawnPoolDispatcher = all {
    poolDispatcherGiven,
    nextSlot <= 4,
    defaultHasPool' = defaultHasPool,
    balancingConfigured' = balancingConfigured,
    poolDispatcherGiven' = poolDispatcherGiven,
    balancingSlot' = balancingSlot,
    balancingParallelism' = balancingParallelism,
    balancingThroughput' = balancingThroughput,
    lastLookupOk' = true,
    if (poolDispSlot == 0 and defaultHasPool) all {
      poolDispSlot' = nextSlot,
      poolDispParallelism' = 3,
      poolDispThroughput' = 11,
      nextSlot' = nextSlot + 1,
      lastPoolSlot' = nextSlot,
    } else all {
      poolDispSlot' = poolDispSlot,
      poolDispParallelism' = poolDispParallelism,
      poolDispThroughput' = poolDispThroughput,
      nextSlot' = nextSlot,
      lastPoolSlot' = poolDispSlot,
    },
  }

  // Negative control: looking up a `pool-dispatcher` whose deployment section
  // does not configure a pool-dispatcher is refused and allocates no slot.
  action lookupUnconfiguredPoolDispatcher = all {
    defaultHasPool' = defaultHasPool,
    balancingConfigured' = balancingConfigured,
    poolDispatcherGiven' = poolDispatcherGiven,
    balancingSlot' = balancingSlot,
    poolDispSlot' = poolDispSlot,
    balancingParallelism' = balancingParallelism,
    balancingThroughput' = balancingThroughput,
    poolDispParallelism' = poolDispParallelism,
    poolDispThroughput' = poolDispThroughput,
    nextSlot' = nextSlot,
    lastLookupOk' = false,
    lastPoolSlot' = 0,
  }

  action idle = all {
    defaultHasPool' = defaultHasPool,
    balancingConfigured' = balancingConfigured,
    poolDispatcherGiven' = poolDispatcherGiven,
    balancingSlot' = balancingSlot,
    poolDispSlot' = poolDispSlot,
    balancingParallelism' = balancingParallelism,
    balancingThroughput' = balancingThroughput,
    poolDispParallelism' = poolDispParallelism,
    poolDispThroughput' = poolDispThroughput,
    nextSlot' = nextSlot,
    lastLookupOk' = lastLookupOk,
    lastPoolSlot' = lastPoolSlot,
  }

  action step = any {
    spawnBalancing,
    spawnPoolDispatcher,
    lookupUnconfiguredPoolDispatcher,
    idle,
  }

  val invariant = all {
    balancingSlot >= 0,
    poolDispSlot >= 0,
    balancingSlot > 0 implies balancingSlot < nextSlot,
    poolDispSlot > 0 implies poolDispSlot < nextSlot,
    (balancingSlot > 0 and poolDispSlot > 0) implies balancingSlot != poolDispSlot,
    (balancingSlot > 0 or poolDispSlot > 0) implies defaultHasPool,
    balancingSlot > 0 implies (balancingParallelism == 1 and balancingThroughput == 5),
    poolDispSlot > 0 implies (poolDispParallelism == 3 and poolDispThroughput == 11),
  }

  run balancingInheritsDefaultExecutorTest = init
    .then(spawnBalancing)
    .then(spawnBalancing)
    .expect(
      balancingSlot == 2
        and balancingParallelism == 1
        and balancingThroughput == 5
        and lastPoolSlot == 2
        and lastLookupOk
        and nextSlot == 3
        and invariant
    )

  run poolDispatcherResolvesAndInheritsTest = init
    .then(spawnPoolDispatcher)
    .then(spawnPoolDispatcher)
    .then(lookupUnconfiguredPoolDispatcher)
    .expect(
      poolDispSlot == 2
        and poolDispParallelism == 3
        and poolDispThroughput == 11
        and not(lastLookupOk)
        and lastPoolSlot == 0
        and nextSlot == 3
        and invariant
    )
}
