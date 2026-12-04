"""The fixture of crates/fraktor-actor/specs/actor_termination.qnt."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

RUNS = (
    "aWatchingParentLearnsOfItsChildFirstTest",
    "anEscalatedStartFailureIsRetriedAfterTheParentRestartTest",
    "aParentsRestartRecreatesTheChildrenItKeepsTest",
    "aResumeAnswersThePerpetratorsFailureTest",
    "aKilledGuardianStopsEveryActorTest",
    "aFailingGuardianDeciderStopsTheGuardianTest",
    "noTopLevelActorStartsUnderADownGuardianTest",
    "aPanickingPreRestartStillRestartsTest",
    "aTopLevelActorTellsTheGuardianWhenItsDeciderFailsTest",
    "aPanickingPreRestartDoesNotSkipTheNextPreRestartTest",
)
INIT = "action initWith(md: Mode, afo: bool): bool = initWithRoot(md, afo, false)"
ACTOR_FIELDS = ("phase", "inc", "inst", "instance", "postStops", "restarts", "preRestarts", "children", "sys", "stash")


def project_world(world: dict) -> dict:
    """The parts of `w` the replay of actor_termination reads."""
    actors = [[name, {field: actor[field] for field in ACTOR_FIELDS}] for name, actor in world["actors"]["#map"]]
    kept = {field: world[field] for field in ("rootChildren", "guardianDown", "fnRoot")}
    # The notices are keyed by a record, which a Rust map cannot take as a key.
    notices = [{"#tup": [ref["name"], ref["inc"], count]} for ref, count in world["notices"]["#map"]]
    return {"actors": {"#map": actors}, "notices": notices, **kept}


# The runs from `init` that leave nothing pending before each input and at
# the end, so the system can run until idle between inputs.
FIXTURE = Fixture(
    spec="crates/fraktor-actor/specs/actor_termination.qnt",
    out="crates/fraktor-actor/tests/actor_termination_traces.json",
    runs=RUNS,
    fields=("w",),
    project=lambda field, value: project_world(value),
    mutants=tuple(
        Mutant(name, ((INIT,
                       INIT.replace("initWithRoot(md,", f"initWithRoot({mode},")),), runs)
        for name, mode, runs in (
            ("notify_before_post_stop", "NotifyBeforePostStop",
             ("aWatchingParentLearnsOfItsChildFirstTest", "aFailingGuardianDeciderStopsTheGuardianTest")),
            ("notify_twice", "NotifyTwice",
             ("aWatchingParentLearnsOfItsChildFirstTest", "aKilledGuardianStopsEveryActorTest",
              "aFailingGuardianDeciderStopsTheGuardianTest")),
            ("ignore_undecided_recreate", "IgnoreUndecidedRecreate", ("anEscalatedStartFailureIsRetriedAfterTheParentRestartTest",)),
            ("no_survivor_recreate", "NoSurvivorRecreate",
             ("aParentsRestartRecreatesTheChildrenItKeepsTest",
              "anEscalatedStartFailureIsRetriedAfterTheParentRestartTest")),
            ("guardian_keeps_spawning", "GuardianKeepsSpawning", ("noTopLevelActorStartsUnderADownGuardianTest",)),
            ("guardian_ignores_failure", "GuardianIgnoresFailure", ("aFailingGuardianDeciderStopsTheGuardianTest",)),
            ("pre_restart_panic_aborts", "PreRestartPanicAborts", ("aPanickingPreRestartStillRestartsTest",)),
            ("pre_restart_panic_fatal", "PreRestartPanicFatal", ("aPanickingPreRestartDoesNotSkipTheNextPreRestartTest",)),
            ("untold_escalation", "UntoldEscalation", ("untoldEscalationLeavesTheParentSuspendedTest",)),
        )
    ),
)
