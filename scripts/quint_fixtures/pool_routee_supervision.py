"""The fixture of crates/fraktor-actor/specs/pool_routee_supervision.qnt."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "pool_routee_supervision",
    runs=("poolEscalatesTest",),
    fields=("pool",),
    mutants=(
        Mutant("restart_in_pool", (), ("restartInPoolTest",)),
        Mutant("grown_restarts_alone", (), ("grownRestartsAloneTest",)),
    ),
)
