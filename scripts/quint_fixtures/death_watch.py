"""The fixture of crates/fraktor-actor/specs/death_watch.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

CELLS = ("c", "o", "p", "w")
PHASE_TAGS = {"0": "Open", "1": "Stopping", "2": "Closed"}
DEAD_EVENTS = {
    "1": {"tag": "Suppressed", "value": "DWN"},
    "2": {"tag": "Dead", "value": "Watch"},
    "3": {"tag": "Dead", "value": "Unwatch"},
    "4": {"tag": "Suppressed", "value": "Unwatch"},
    "5": {"tag": "Dead", "value": "DWN"},
}


def project(field: str, value: object) -> object:
    if field == "phase":
        return {
            "#map": [
                [actor, {"tag": PHASE_TAGS[str(code["#bigint"])], "value": {"#tup": []}}]
                for actor, code in value["#map"]
            ]
        }
    if field == "deadLetters":
        return [DEAD_EVENTS[str(code["#bigint"])] for code in value]
    if field == "watching":
        grouped: dict[str, list[str]] = {cell: [] for cell in CELLS}
        for pair in value["#set"]:
            watcher, watchee = pair["#tup"]
            grouped.setdefault(watcher, []).append(watchee)
        return {"#map": [[cell, {"#set": sorted(grouped[cell])}] for cell in CELLS]}
    return value


# The runs from `init` that end with nothing left to deliver. The broken
# modes that keep these runs executable are the mutants.
FIXTURE = actor_fixture("death_watch",
    runs=("closedWatchWitnessTest", "parentT4WitnessTest", "parentNotWatchingWitnessTest",
          "crossSystemWatchWitnessTest", "preRestartWitnessTest", "uidClashRecreatedChildIsWatchedAfreshTest",
          "externalDwnIgnoredWhenNotWatchingTest", "unwatchRewatchWitnessTest", "externalWatcherNotifiedOnStopTest",
          "externalDwnIgnoredWhileTerminatedQueuedTest"),
    fields=("phase", "watching", "childHeld", "normal", "delivered", "deadLetters"),
    project=project,
    mutants=(
        Mutant("ignore_dwn_if_not_watching", (), ("ignoreDwnIfNotWatchingTest",)),
        Mutant("foreign_watch", (), ("foreignWatchAnsweredAsClosedTest",)),
        Mutant("no_unwatch", (), ("preRestartKeepsWatchTest",)),
        Mutant("drop_external_watchers_on_stop", (), ("dropExternalWatchersOnStopTest",)),
        Mutant("external_dwn_when_not_watching", (), ("externalDwnWhenNotWatchingTest",)),
        Mutant("deliver_external_dwn_while_terminated_queued", (), ("deliverExternalDwnWhileTerminatedQueuedTest",)),
        Mutant("drop_terminated_on_deliver_dwn", (), ("dropTerminatedOnDeliverDwnTest",)),
    ),
)
