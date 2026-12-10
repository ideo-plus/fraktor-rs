# SPDX-License-Identifier: Apache-2.0
"""Standard-library deadline timer schedule / stop / deliver traces (#2176)."""

from __future__ import annotations

from quint_fixtures import Fixture

# The replay cannot tell a decision that waits for its deadline from one a
# stop keeps from running: both have not run.
NOT_RUN = {"Idle", "Pending", "Cancelled"}


def phase(entry: dict) -> str:
    return "NotRun" if entry["tag"] in NOT_RUN else entry["tag"]


def observed_state(_field: str, state: dict) -> dict:
    entries = sorted(state["phase"]["#map"], key=lambda pair: int(pair[0]["#bigint"]))
    return {"phases": [phase(value) for _, value in entries]}


FIXTURE = Fixture(
    spec="crates/fraktor-actor-adaptor-std/specs/std_deadline_timer.qnt",
    out="crates/fraktor-actor-adaptor-std/tests/std_deadline_timer_traces.json",
    runs=(
        "dueDecisionDeliversTest",
        "stopBeforeDeadlineStopsTest",
        "stopAfterRunDoesNothingTest",
        "droppedStopJobStillRunsTest",
        "blockedDeliveryDoesNotDelayOthersTest",
        "decisionReschedulesFromTimerThreadTest",
        "cancelIgnoredViolatesInvariantTest",
        "cancelOnDropViolatesInvariantTest",
        "singleDeliveryThreadViolatesInvariantTest",
        "decideUnderLockViolatesInvariantTest",
    ),
    fields=("s",),
    project=observed_state,
)
