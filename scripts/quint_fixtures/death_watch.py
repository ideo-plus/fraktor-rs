"""The fixture of crates/fraktor-actor/specs/death_watch.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

# The runs from `init` that end with nothing left to deliver. The broken
# modes that keep these runs executable are the mutants.
FIXTURE = actor_fixture("death_watch",
    runs=("closedWatchWitnessTest", "parentT4WitnessTest", "parentNotWatchingWitnessTest",
          "crossSystemWatchWitnessTest", "preRestartWitnessTest", "uidClashRecreatedChildIsWatchedAfreshTest"),
    fields=("phase", "watching", "childHeld", "delivered", "deadLetters"),
    mutants=(
        Mutant("ignore_dwn_if_not_watching",
               (("action init = initWith(Ok)", "action init = initWith(IgnoreDWNIfNotWatching)"),), ("parentNotWatchingWitnessTest",)),
        Mutant("foreign_watch", (), ("foreignWatchAnsweredAsClosedTest",)), Mutant("no_unwatch", (), ("preRestartKeepsWatchTest",)),
    ),
)
