"""The fixture of crates/fraktor-actor/specs/death_watch_debug.qnt."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "death_watch_debug",
    runs=("registrationChangesTest", "lifecycleDisabledTest"),
    fields=("registration",),
    mutants=(Mutant("missing_logs", (), ("missingLogsTest",)),),
)
