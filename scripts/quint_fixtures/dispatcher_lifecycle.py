"""The fixture of crates/fraktor-actor/specs/dispatcher_lifecycle.qnt (#1513)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture


FIXTURE = actor_fixture(
    "dispatcher_lifecycle",
    runs=(
        "idleShutsDownAfterTimeoutTest",
        "arrivalBeforeTimeoutKeepsExecutorTest",
        "leavingTwiceReschedulesTest",
        "workAfterShutdownRecreatesTest",
        "taskAfterTerminateShutsDownTest",
        "closingRunsTheWaitingShutdownTest",
        "closingWhileRescheduledShutsDownTest",
        "droppedTimerShutsDownTest",
        "concurrentCallerWaitsForCreationTest",
        "waiterCreatesAfterFactoryPanicTest",
        "lastLeaveRetiresCreationTest",
        "stalePanicLeavesCreationFreeTest",
        "newCreationBesideStaleCallTest",
        "racingCallersShareOneExecutorTest",
        "racerInstallsFirstTest",
        "racerSurvivesReserverPanicTest",
        "terminateRetiresCreationTest",
    ),
    fields=(
        "inhabitants", "schedule", "live", "timers", "schedulerOpen", "shutdowns", "stranded", "hostWaits", "first",
        "second",
    ),
    mutants=(
        Mutant("no_recreate", (), ("noRecreateStrandsTest",)),
        Mutant("ignore_inhabitants", (), ("ignoreInhabitantsShutsBusyTest",)),
        Mutant("forget_schedule", (), ("forgetScheduleKeepsIdleTest",)),
        Mutant("forget_waiters", (), ("forgetWaitersStrandsWaiterTest",)),
        Mutant("racing_create", (), ("racingCreateMakesTwoTest",)),
        Mutant("refuse_without_waiting", (), ("refuseWithoutWaitingStrandsTest",)),
    ),
)
