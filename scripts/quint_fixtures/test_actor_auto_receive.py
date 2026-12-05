"""The fixture of crates/fraktor-testkit/specs/test_actor_auto_receive.qnt (#1192)."""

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
    ),
    fields=("running", "watched", "deadLetters", "terminated", "identified", "unidentified"),
    project=project,
    mutants=(
        # The behavior before #1192: Identify enters the queue of a running target and is not answered.
        Mutant(
            "identify_is_a_message",
            (
                ("identified' = if (running) identified + 1 else identified,", "identified' = identified,"),
                (
                    "queued' = queued,\n    running' = running,",
                    "queued' = if (running) queued + 1 else queued,\n    running' = running,",
                ),
            ),
            runs=("identifyIsAnsweredByTheTargetTest", "stopLeavesTheQueueToDeadLettersTest"),
        ),
        # The behavior before #1192: Kill enters the queue and the target keeps running.
        Mutant(
            "kill_is_a_message",
            (("action sendKill = stop", "action sendKill = sendMessage"),),
            runs=("killStopsTheWatchedTargetTest",),
        ),
        # The behavior before #1192: the stopped target keeps its queue from dead letters.
        Mutant("queue_is_kept", (("deadLetters' = deadLetters + queued,", "deadLetters' = deadLetters,"),)),
    ),
)
