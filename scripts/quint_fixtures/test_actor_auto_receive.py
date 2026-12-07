"""The fixture of crates/fraktor-testkit/specs/test_actor_auto_receive.qnt (#1192, #1257, #1213)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-testkit/specs/test_actor_auto_receive.qnt",
    out="crates/fraktor-testkit/tests/test_actor_auto_receive_traces.json",
    runs=(
        "identifyIsAnsweredByTheTargetTest",
        "killStopsTheWatchedTargetTest",
        "stopLeavesTheQueueToDeadLettersTest",
        "identifyFromAnotherThreadIsAnsweredTest",
        "killFromAnotherThreadStopsTheWatchedTargetTest",
        "messageInHandGoesToDeadLettersTest",
        "autoPilotChainsUntilNoAutoPilotTest",
        "spawnChildWithStrategyTest",
    ),
    fields=(
        "running",
        "watched",
        "deadLetters",
        "terminated",
        "identified",
        "unidentified",
        "senderFailed",
        "lettersBeforeTerminated",
        "killErrors",
        "autoPilotHandled",
        "spawnedChildren",
        "supervisedChildren",
    ),
    project=project,
    mutants=(
        # The behavior before #1192: Identify enters the queue of a running target and is not answered.
        Mutant(
            "identify_is_a_message",
            (
                (
                    "    identified' = if (running) identified + 1 else identified,\n"
                    "    unidentified' = if (running) unidentified else unidentified + 1,\n"
                    "    liveIdentifies' = if (running) liveIdentifies + 1 else liveIdentifies,\n"
                    "    stoppedIdentifies' = if (running) stoppedIdentifies else stoppedIdentifies + 1,\n"
                    "    queued' = queued,",
                    "    identified' = identified,\n"
                    "    unidentified' = if (running) unidentified else unidentified + 1,\n"
                    "    liveIdentifies' = if (running) liveIdentifies + 1 else liveIdentifies,\n"
                    "    stoppedIdentifies' = if (running) stoppedIdentifies else stoppedIdentifies + 1,\n"
                    "    queued' = if (running) queued + 1 else queued,",
                ),
            ),
            runs=("identifyIsAnsweredByTheTargetTest", "stopLeavesTheQueueToDeadLettersTest"),
        ),
        # The behavior before #1192: Kill enters the queue and the target keeps running.
        Mutant(
            "kill_is_a_message",
            (("action sendKill = stopLogging(1, true)", "action sendKill = sendMessage"),),
            runs=("killStopsTheWatchedTargetTest",),
        ),
        # The behavior before #1192: the stopped target keeps its queue from dead letters.
        Mutant(
            "queue_is_kept",
            (("deadLetters' = deadLetters + queued,", "deadLetters' = deadLetters,"),),
            runs=(
                "identifyIsAnsweredByTheTargetTest",
                "killStopsTheWatchedTargetTest",
                "stopLeavesTheQueueToDeadLettersTest",
            ),
        ),
        # The first form of #1192 (#1257): a sender that does not drive the system enters it
        # while another thread drives it, fails, and the target neither answers nor stops.
        Mutant(
            "sender_enters_the_system",
            (
                (
                    "action sendIdentifyFromAnotherThread = sendIdentify",
                    "action sendIdentifyFromAnotherThread = failFromAnotherThread",
                ),
                (
                    "action sendKillFromAnotherThread = stopLogging(1, true)",
                    "action sendKillFromAnotherThread = failFromAnotherThread\n\n"
                    "  action failFromAnotherThread = all {\n"
                    "    sent < 4,\n"
                    "    sent' = sent + 1,\n"
                    "    senderFailed' = true,\n"
                    "    running' = running, watched' = watched, queued' = queued, deadLetters' = deadLetters,\n"
                    "    terminated' = terminated, identified' = identified, unidentified' = unidentified,\n"
                    "    lettersBeforeTerminated' = lettersBeforeTerminated, killErrors' = killErrors,\n"
                    "    stoppedByKill' = stoppedByKill, liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,\n"
                    "    autoPilotActive' = autoPilotActive, autoPilotHandled' = autoPilotHandled,\n"
                    "    expectedAutoPilotHandled' = expectedAutoPilotHandled,\n"
                    "    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,\n"
                    "    expectedSupervisedChildren' = expectedSupervisedChildren, expectedQueued' = expectedQueued,\n"
                    "  }",
                ),
            ),
            runs=("identifyFromAnotherThreadIsAnsweredTest", "killFromAnotherThreadStopsTheWatchedTargetTest"),
        ),
        # The first form of #1192 (#1257): the message in hand enters the queue after the stop
        # took its copy, and the message behind it stays pending; neither reaches dead letters.
        Mutant(
            "in_hand_is_kept",
            (("deadLetters' = deadLetters + queued + 2,", "deadLetters' = deadLetters + queued,"),),
            runs=("messageInHandGoesToDeadLettersTest",),
        ),
        # The behavior before #1213: the function reference that stood for the test actor told
        # its watchers before it sent its queue to dead letters.
        Mutant(
            "terminated_first",
            (
                (
                    "lettersBeforeTerminated' = if (watched) deadLetters + queued else 0,",
                    "lettersBeforeTerminated' = if (watched) deadLetters else 0,",
                ),
            ),
            runs=("killStopsTheWatchedTargetTest", "stopLeavesTheQueueToDeadLettersTest"),
        ),
        # The behavior before #1213: the function reference stopped on Kill without a failure,
        # so nothing logged an Error.
        Mutant(
            "kill_is_silent",
            (
                ("action sendKill = stopLogging(1, true)", "action sendKill = stopLogging(0, true)"),
                ("action sendKillFromAnotherThread = stopLogging(1, true)", "action sendKillFromAnotherThread = stopLogging(0, true)"),
            ),
            runs=("killStopsTheWatchedTargetTest", "killFromAnotherThreadStopsTheWatchedTargetTest"),
        ),
        # #1851: AutoPilot continues handling messages after returning NoAutoPilot.
        Mutant(
            "auto_pilot_continues_after_stop",
            (
                (
                    "autoPilotHandled' = if (running and autoPilotActive) autoPilotHandled + 1 else autoPilotHandled,",
                    "autoPilotHandled' = if (running) autoPilotHandled + 1 else autoPilotHandled,",
                ),
            ),
            runs=("autoPilotChainsUntilNoAutoPilotTest",),
        ),
        # #1851: Spawn ignores the supplied supervisor strategy.
        Mutant(
            "spawn_ignores_strategy",
            (
                (
                    "supervisedChildren' = if (withStrategy) supervisedChildren + 1 else supervisedChildren,",
                    "supervisedChildren' = supervisedChildren,",
                ),
            ),
            runs=("spawnChildWithStrategyTest",),
        ),
    ),
)
