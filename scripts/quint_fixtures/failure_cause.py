"""The fixture of crates/fraktor-actor/specs/failure_cause.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "restartHandsTheThrownValueToTheHooksTest",
    "aFailedPostRestartWrapsTheRestartCauseTest",
    "escalateHandsTheSameValueUpAndToTheSurvivorTest",
    "aThrowingDeciderEscalatesItsOwnValueTest",
)

# Each mutant runs `init` in one of the spec's broken modes, for the runs
# whose observed causes that mode changes.
FIXTURE = actor_fixture("failure_cause",
    runs=RUNS,
    fields=("w",),
    mutants=tuple(
        Mutant(name, (("action init = initWith(Fixed)", f"action init = initWith({mode})"),), runs)
        for name, mode, runs in (
            ("kind_only", "KindOnly", ("restartHandsTheThrownValueToTheHooksTest",)),
            ("drops_original", "DropsOriginal", ("aFailedPostRestartWrapsTheRestartCauseTest",)),
            ("post_restart_without_cause", "PostRestartWithoutCause", ("restartHandsTheThrownValueToTheHooksTest",)),
        )
    ),
    project=lambda field, value: {"seen": value["seen"]},
)
