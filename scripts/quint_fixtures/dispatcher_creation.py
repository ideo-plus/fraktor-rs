"""The fixture of crates/fraktor-actor/specs/dispatcher_creation.qnt (#1513)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture


FIXTURE = actor_fixture(
    "dispatcher_creation",
    runs=(
        "concurrentCallerWaitsForCreationTest",
        "waiterCreatesAfterFactoryPanicTest",
        "lastLeaveRetiresCreationTest",
        "stalePanicLeavesCreationFreeTest",
        "newCreationBesideStaleCallTest",
        "terminateRetiresCreationTest",
        "racingCallersShareOneExecutorTest",
        "racerInstallsFirstTest",
        "racerSurvivesReserverPanicTest",
        "reentryIsRefusedTest",
        "reentryRacesWithoutContextTest",
    ),
    fields=("hostWaits", "inhabitants", "live", "terminated", "shutdowns", "stranded", "first", "second", "reentry"),
    mutants=(
        Mutant("forget_waiters", (), ("forgetWaitersStrandsWaiterTest",)),
        Mutant("racing_create", (), ("racingCreateMakesTwoTest",)),
        Mutant("refuse_without_waiting", (), ("refuseWithoutWaitingStrandsTest",)),
        Mutant("reentry_waits", (), ("reentryWaitsTest",)),
    ),
)
