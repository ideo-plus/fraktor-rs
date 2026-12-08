"""The fixture of crates/fraktor-actor/specs/dispatcher_fallback_executor.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "dispatcher_fallback_executor",
    runs=("balancingInheritsDefaultExecutorTest", "poolDispatcherResolvesAndInheritsTest"),
    fields=(
        "balancingSlot",
        "poolDispSlot",
        "balancingParallelism",
        "balancingThroughput",
        "poolDispParallelism",
        "poolDispThroughput",
        "nextSlot",
        "lastLookupOk",
        "lastPoolSlot",
    ),
    mutants=(
        # Before #1753, a config-only balancing dispatcher did not inherit the default executor.
        Mutant(
            "no_fallback_for_balancing",
            (
                (
                    "if (balancingSlot == 0 and defaultHasPool) all {\n"
                    "      balancingSlot' = nextSlot,\n"
                    "      balancingParallelism' = 1,\n"
                    "      balancingThroughput' = 5,\n"
                    "      nextSlot' = nextSlot + 1,\n"
                    "      lastPoolSlot' = nextSlot,",
                    "if (false) all {\n"
                    "      balancingSlot' = nextSlot,\n"
                    "      balancingParallelism' = 1,\n"
                    "      balancingThroughput' = 5,\n"
                    "      nextSlot' = nextSlot + 1,\n"
                    "      lastPoolSlot' = nextSlot,",
                ),
            ),
        ),
        # Before #1754, a deployment pool-dispatcher was not recognized as configured.
        Mutant(
            "pool_dispatcher_not_configured",
            (
                (
                    "    balancingThroughput' = balancingThroughput,\n"
                    "    lastLookupOk' = true,\n"
                    "    if (poolDispSlot == 0 and defaultHasPool) all {",
                    "    balancingThroughput' = balancingThroughput,\n"
                    "    lastLookupOk' = false,\n"
                    "    if (false) all {",
                ),
            ),
        ),
        # Before #2025, a deployment pool-dispatcher ignored its own parallelism and throughput.
        Mutant(
            "pool_dispatcher_ignores_own_params",
            (
                (
                    "      poolDispSlot' = nextSlot,\n"
                    "      poolDispParallelism' = 3,\n"
                    "      poolDispThroughput' = 11,",
                    "      poolDispSlot' = nextSlot,\n"
                    "      poolDispParallelism' = 1,\n"
                    "      poolDispThroughput' = 5,",
                ),
            ),
        ),
    ),
)
