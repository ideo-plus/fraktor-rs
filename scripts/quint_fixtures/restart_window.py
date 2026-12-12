"""The fixture of crates/fraktor-actor/specs/restart_window.qnt (#1542).

The runs the replay takes are the positive runs (`initWith(Fixed, ...)`). Each
mutant starts one of them in a broken mode of the spec instead.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "staysDeadAfterMaxRestartsWithinWindowTest",
    "immortalWithoutMaxOrWindowTest",
    "restartsAfterWindowExpiresTest",
    "stopsAfterMaxRetriesWithoutWindowTest",
    "windowOnlyDefaultsToOneRetryTest",
    "boundaryIsInclusiveTest",
    "zeroRetriesStopsImmediatelyTest",
    "stoppedChildStopsOnlyOnceTest",
)


def project(field: str, value: object) -> object:
    """The part of the world the replay compares, with integers as numbers."""
    def number(entry: object) -> object:
        return int(entry["#bigint"]) if isinstance(entry, dict) and "#bigint" in entry else entry
    def variant(entry: dict) -> object:
        inner = entry["value"]
        return {"tag": entry["tag"], "value": number(inner) if not isinstance(inner, dict) or "#bigint" in inner else 0}
    keys = ("now", "count", "windowStart", "windowStarted", "alive", "restarts", "stops")
    return {"maxRetries": variant(value["maxRetries"]), "window": variant(value["window"]),
            **{key: number(value[key]) for key in keys}}


def broken(name: str, mode: str, run: str) -> Mutant:
    """`run` started in the broken `mode`."""
    return Mutant(name, ((f"run {run} =\n    initWith(Fixed,", f"run {run} =\n    initWith({mode},"),), (run,))


FIXTURE = actor_fixture("restart_window",
    runs=RUNS,
    fields=("w",),
    project=project,
    mutants=(
        broken("strict_window_boundary", "StrictWindowBoundary", "boundaryIsInclusiveTest"),
        broken("no_window_reset", "NoWindowReset", "restartsAfterWindowExpiresTest"),
        broken("window_only_unlimited", "WindowOnlyUnlimited", "windowOnlyDefaultsToOneRetryTest"),
        broken("zero_retries_allows_one", "ZeroRetriesAllowsOne", "zeroRetriesStopsImmediatelyTest"),
        broken("reset_without_window", "ResetWithoutWindow", "stopsAfterMaxRetriesWithoutWindowTest"),
        Mutant(
            "stop_twice",
            (
                ("run stoppedChildStopsOnlyOnceTest =\n    initWith(Fixed,",
                 "run stoppedChildStopsOnlyOnceTest =\n    initWith(StopTwice,"),
                ("initWith(Fixed, r, win)", "initWith(StopTwice, r, win)"),
            ),
            ("stoppedChildStopsOnlyOnceTest",),
            violates=("deadStaysDead", "stopAgain"),
        ),
    ),
)
