"""The fixture of crates/fraktor-actor/specs/scheduler_worker.qnt (#1513)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture


FIXTURE = actor_fixture(
    "scheduler_worker",
    runs=(
        "closeWaitsForTheTickTest",
        "closeTimesOutTest",
        "closeBetweenTicksTest",
        "failingTaskTest",
        "failingLogTest",
        "failingLogWhileClosingTest",
    ),
    fields=(
        "worker", "stopped", "closer", "tickRuns", "onCloseRuns", "taskFailedLogs", "driverFailedLogs", "goesOnLogs",
        "timeoutLogs",
    ),
    mutants=(
        Mutant("close_does_not_wait", (), ("closeDoesNotWaitTest",)),
        Mutant("driver_dies", (), ("driverDiesTest",)),
    ),
)
