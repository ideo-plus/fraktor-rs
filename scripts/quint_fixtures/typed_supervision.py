"""The fixture of crates/fraktor-actor-typed/specs/typed_supervision.qnt (#2196)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/typed_supervision.qnt",
    out="crates/fraktor-testkit-typed/tests/typed_supervision_traces.json",
    runs=(
        "noStdActorErrorRestartAndLimitTest",
        "typeMismatchEscalatesTest",
        "backoffRestartAndResetTest",
        "unlimitedStartFailureStopsTest",
        "restartWaitsForChildTest",
        "backoffStartRetryHitsMaxRestartsTest",
        "stopSupervisionSuppressesParentErrorLogTest",
    ),
    fields=(
        "strategy",
        "targetErr",
        "maxRestarts",
        "stopChildren",
        "catcherEnabled",
        "phase",
        "restartCount",
        "waitingChildren",
        "stashLen",
        "droppedCount",
        "timersActive",
        "preRestartCount",
        "escalated",
        "childFailedSent",
        "parentErrorLogged",
        "errorLogCount",
        "lastAction",
    ),
    mutants=(
        # Bug 1: mismatched error type is caught locally instead of escalating.
        Mutant(
            "mismatched_type_caught",
            (
                (
                    '  pure def matchesTarget(target: str, err: str): bool =\n    target == "Any" or target == err',
                    "  pure def matchesTarget(target: str, err: str): bool =\n    true",
                ),
            ),
            runs=("typeMismatchEscalatesTest",),
        ),
        # Bug 2: restart completes while stopped children are still terminating.
        Mutant(
            "restart_before_children_stop",
            (
                (
                    '        val immediate = strategy == "Restart" and toStop == 0\n        all {\n          phase\' = if (immediate) "Running" else "WaitingRestart",',
                    '        val immediate = strategy == "Restart"\n        all {\n          phase\' = if (immediate) "Running" else "WaitingRestart",',
                ),
            ),
            runs=("restartWaitsForChildTest",),
        ),
        # Bug 3: unlimited Restart restarts on start failure, causing an infinite loop.
        Mutant(
            "unlimited_start_restart_loops",
            (
                (
                    '    val unlimitedRestartLoop = strategy == "Restart" and maxRestarts == -1',
                    "    val unlimitedRestartLoop = false",
                ),
            ),
            runs=("unlimitedStartFailureStopsTest",),
        ),
        # Bug 4: parent ActorAdapter / user guardian logs TypedActorFailedError again (#2278).
        Mutant(
            "parent_logs_typed_actor_failed",
            (
                (
                    "  pure def parentLogsTypedFailed: bool = false",
                    "  pure def parentLogsTypedFailed: bool = true",
                ),
            ),
            runs=("stopSupervisionSuppressesParentErrorLogTest",),
        ),
    ),
)
