"""The fixture of crates/fraktor-actor/specs/death_watch.qnt."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

# The runs from `init` that end with nothing left to deliver. The broken
# modes that keep these runs executable are the mutants.
FIXTURE = Fixture(
    spec="crates/fraktor-actor/specs/death_watch.qnt",
    out="crates/fraktor-actor/tests/death_watch_traces.json",
    runs=("closedWatchWitnessTest", "parentT4WitnessTest", "parentNotWatchingWitnessTest",
          "crossSystemWatchWitnessTest", "preRestartWitnessTest"),
    fields=("phase", "watching", "childHeld", "delivered", "deadLetters"),
    mutants=(
        Mutant("ignore_dwn_if_not_watching",
               (("action init = initWith(Ok)", "action init = initWith(IgnoreDWNIfNotWatching)"),), ("parentNotWatchingWitnessTest",)),
        Mutant("foreign_watch", (), ("foreignWatchAnsweredAsClosedTest",)), Mutant("no_unwatch", (), ("preRestartKeepsWatchTest",)),
    ),
)
