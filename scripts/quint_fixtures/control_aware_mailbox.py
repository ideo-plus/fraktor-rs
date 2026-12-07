"""The fixture of crates/fraktor-actor/specs/control_aware_mailbox.qnt (#1547).

The runs the replay takes are the positive runs: the `bug*Test` runs use bug
actions the replay has no call for. Each mutant changes the queue's own
actions the same way one bug action does.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "priorityAndFifoTest",
    "controlFifoTest",
    "boundedOverflowToDeadLettersTest",
    "unboundedAcceptsPastCapTest",
)


def project(field: str, value: object) -> object:
    """Integers as numbers, variant tags with their values, lists as lists."""
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and "tag" in value:
        inner = value["value"]
        if isinstance(inner, dict) and "#tup" in inner:
            return {"tag": value["tag"]}
        return {"tag": value["tag"], **{key: project(key, entry) for key, entry in inner.items()}}
    if isinstance(value, dict):
        return {key: project(key, entry) for key, entry in value.items()}
    if isinstance(value, list):
        return [project(field, entry) for entry in value]
    return value


FIXTURE = actor_fixture("control_aware_mailbox",
    runs=RUNS,
    fields=("bounded", "controlQueue", "normalQueue", "lastDequeued", "lastOverflowed"),
    project=project,
    mutants=(
        # `dequeue` takes a normal message while a control message waits
        # (bugNormalBeforeControlTest).
        Mutant("normal_before_control", (
            ("    if (controlQueue.length() > 0) all {\n      controlQueue' = controlQueue.tail(),",
             "    if (controlQueue.length() > 0 and normalQueue.length() == 0) all {\n"
             "      controlQueue' = controlQueue.tail(),"),
        ), ("priorityAndFifoTest", "controlFifoTest")),
        # A bounded queue takes a control message past its capacity
        # (bugExceedsCapacityTest).
        Mutant("control_exceeds_capacity", (
            ("if (not(bounded) or totalQueued(controlQueue, normalQueue) < CAP) all {\n"
             "      controlQueue' = controlQueue.append(nextId),",
             "if (true) all {\n      controlQueue' = controlQueue.append(nextId),"),
        ), ("boundedOverflowToDeadLettersTest",)),
        # `dequeue` takes the newest control message (bugControlLifoTest).
        Mutant("control_lifo", (
            ("      controlQueue' = controlQueue.tail(),\n      normalQueue' = normalQueue,\n"
             "      takeOut(Control, controlQueue.head()),",
             "      controlQueue' = controlQueue.slice(0, controlQueue.length() - 1),\n      normalQueue' = normalQueue,\n"
             "      takeOut(Control, controlQueue[controlQueue.length() - 1]),"),
        ), ("controlFifoTest",)),
        # A control message goes in with the number of the message the full
        # queue refused just before (bugReusesRejectedIdTest).
        Mutant("control_reuses_rejected_id", (
            ("if (not(bounded) or totalQueued(controlQueue, normalQueue) < CAP) all {\n"
             "      controlQueue' = controlQueue.append(nextId),",
             "if (not(bounded) or totalQueued(controlQueue, normalQueue) < CAP) all {\n"
             "      controlQueue' = controlQueue.append(if (deadCount > 0) nextId - 1 else nextId),"),
        ), ("boundedOverflowToDeadLettersTest",)),
    ),
)
