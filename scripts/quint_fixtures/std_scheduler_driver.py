# SPDX-License-Identifier: Apache-2.0
"""`RevolverSchedulerDriver` tick / sleep / close / drop traces (#2176)."""

from __future__ import annotations

from quint_fixtures import Fixture


def observed_state(_field: str, state: dict) -> dict:
    return {
        "phase": state["phase"]["tag"],
        "ticks": int(state["ticks"]["#bigint"]),
        "closes": int(state["closes"]["#bigint"]),
        "closer": state["closer"]["tag"],
    }


FIXTURE = Fixture(
    spec="crates/fraktor-actor-adaptor-std/specs/std_scheduler_driver.qnt",
    out="crates/fraktor-actor-adaptor-std/tests/std_scheduler_driver_traces.json",
    runs=(
        "advancedTicksAgainTest",
        "closeWakesSleepingDriverTest",
        "closeWaitsForTickInFlightTest",
        "dropOnDriverThreadEndsTest",
        "closeSkipsJoinViolatesInvariantTest",
        "missedWakeOnCloseViolatesInvariantTest",
        "joinSelfOnDropViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
