"""The fixture of crates/fraktor-actor/specs/lifecycle_debug.qnt."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "lifecycle_debug",
    runs=("lifecycleTest", "lifecycleDisabledTest"),
    fields=("lifecycle",),
    mutants=(Mutant("stopping_only", (), ("stoppingOnlyTest",)),),
)
