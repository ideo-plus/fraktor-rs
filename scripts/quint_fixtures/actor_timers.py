"""The fixture of crates/fraktor-actor/specs/actor_timers.qnt (#1540).

Every positive run of the spec. Each mutant starts the spec in one of the
broken modes its `bug*Test` runs check, and keeps the runs in which the
broken mode changes what the replay sees.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "singleTimerFiresOnceAndStopsTest",
    "singleTaskCannotFireAgainWhileQueuedTest",
    "singleTaskCanFireAfterReplacingQueuedGenerationTest",
    "nonInfluencingTimerKeepsDeadlineTest",
    "influencingTimerRearmsDeadlineTest",
    "discardedNonInfluencingTimerKeepsDeadlineTest",
    "discardedInfluencingTimerRearmsDeadlineTest",
    "repeatingTimerFiresMultipleTimesTest",
    "repeatingTaskCanFireAgainWhileQueuedTest",
    "replaceTimerDiscardsEnqueuedOldGenTest",
    "cancelTimerDiscardsEnqueuedTimerTest",
    "restartCancelsActiveTimersTest",
    "restartDiscardsOldIncarnationSameKeySameGenAlt1Test",
    "restartDiscardsOldIncarnationAfterBumpAlt2Test",
    "stopCancelsActiveTimersTest",
    "autoReceivedPoisonPillStopsActorTest",
    "supervisionPassesUnwrappedTimerMsgToPreRestartTest",
    "stashUnstashesUnwrappedTimerMessageTest",
    "restartUnstashesStashedTimerMessageTest",
)


def payload(value: dict) -> str:
    """The payload seen by the actor's receive."""
    if value["tag"] == "Tick":
        return f"Tick({int(value['value']['#bigint'])})"
    return value["tag"]


def project(_field: str, world: dict) -> dict:
    """What the replay can see of the actor: the payloads its receive took,
    whether it is alive, its active timer keys, and what `preRestart` and
    `postStop` saw."""
    return {
        "delivered": [payload(entry) for entry in world["delivered"]],
        "alive": world["alive"],
        "timers": sorted(key for key, _ in world["timers"]["#map"]),
        "preRestart": [[entry["timerActive"], entry["unwrapped"]] for entry in world["preRestartLog"]],
        "postStop": [entry["timerActive"] for entry in world["postStopLog"]],
        "queued": len(world["mailbox"]),
        "timerDeadlineRearms": int(world["timerDeadlineRearms"]["#bigint"]),
    }


def broken(mode: str, runs: tuple[str, ...], violates: tuple[str, str] | None = None) -> Mutant:
    """The spec started in `mode` instead of `Fixed`."""
    return Mutant(mode, (("action init: bool = initWith(Fixed)", f"action init: bool = initWith({mode})"),),
                  runs, violates=violates)


FIXTURE = actor_fixture("actor_timers",
    runs=RUNS,
    fields=("w",),
    project=project,
    mutants=(
        # In alt 2 the stale tick also carries an old generation, so the
        # generation check still drops it.
        broken("BugIgnoreOwner", ("restartDiscardsOldIncarnationSameKeySameGenAlt1Test",)),
        broken("BugIgnoreGen", ("replaceTimerDiscardsEnqueuedOldGenTest",)),
        broken("BugKeepSingleActive", ("singleTimerFiresOnceAndStopsTest",)),
        broken("BugSkipCancelOnRestart", ("restartCancelsActiveTimersTest",)),
        broken("BugSkipCancelOnStop", ("stopCancelsActiveTimersTest",)),
        broken("BugPassWrappedOnFail", ("supervisionPassesUnwrappedTimerMsgToPreRestartTest",)),
        broken("BugStashWrappedTimer", ("stashUnstashesUnwrappedTimerMessageTest",)),
        Mutant("BugRefireSingleTask", (
            ("action init: bool = initWith(Fixed)", "action init: bool = initWith(BugRefireSingleTask)"),
            ('.then(fireTimer("T"))\n      .then(fireTimer("T"))\n      .fail()',
             '.then(fireTimer("T"))\n      .then(fireTimer("T"))'),
        ), ("singleTaskCannotFireAgainWhileQueuedTest",), violates=("singleTaskEnqueuedAtMostOnce", "fireTimer")),
        broken("BugLoseTimeoutMarker", ("nonInfluencingTimerKeepsDeadlineTest", "discardedNonInfluencingTimerKeepsDeadlineTest"),
               ("timerEnvelopePreservesTimeoutMarker", "fireTimer")),
        # A restart that drops the stash instead of putting it back
        # (Stash.scala:88-90). The new incarnation has nothing to receive, so
        # the copy leaves out the delivery after the restart.
        Mutant("RestartDropsStash", (
            ("      timers: Map(),\n      mailbox: w.stash.concat(w.mailbox),\n", "      timers: Map(),\n"),
            (".then(triggerRestart)\n      .then(deliverNext)", ".then(triggerRestart)"),
        ), ("restartUnstashesStashedTimerMessageTest",)),
    ),
)
