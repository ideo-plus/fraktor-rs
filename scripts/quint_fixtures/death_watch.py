"""The fixture of crates/fraktor-actor/specs/death_watch.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

def project(field: str, value: object) -> object:
    if field == "normal":
        return {"#map": [[actor, len(messages)] for actor, messages in value["#map"]]}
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
        Mutant("ignore_dwn_if_not_watching",
               (("action init = initWith(Ok)", "action init = initWith(IgnoreDWNIfNotWatching)"),), ("parentNotWatchingWitnessTest",)),
        Mutant("foreign_watch", (), ("foreignWatchAnsweredAsClosedTest",)), Mutant("no_unwatch", (), ("preRestartKeepsWatchTest",)),
        Mutant("drop_external_watchers_on_stop", (), ("dropExternalWatchersOnStopTest",)),
        Mutant("external_dwn_when_not_watching", (), ("externalDwnWhenNotWatchingTest",)),
        Mutant("deliver_external_dwn_while_terminated_queued", (), ("deliverExternalDwnWhileTerminatedQueuedTest",)),
    ),
)
