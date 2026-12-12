# SPDX-License-Identifier: Apache-2.0
"""Project the FIFO fork-join replay to public executor inputs and outcomes."""

from __future__ import annotations

from quint_fixtures import Fixture


def number(value: dict) -> int:
    return int(value["#bigint"])


def ids(items: list[dict]) -> list[int]:
    return sorted(number(item) for item in items)


def observed(field: str, state: dict) -> dict:
    if field == "replay":
        move = state["move"]
        tag, value = move["tag"], move.get("value")
        row = {"kind": tag, "cursor": number(state["cursor"])}
        if tag == "Outside":
            row["task"] = number(value)
        elif tag == "Inside":
            row.update(worker=number(value["worker"]), task=number(value["task"]))
        elif tag in {"Claim", "Complete", "Crash", "Wait", "Resume", "Scan", "Park", "Retire"}:
            row["worker"] = number(value)
        return row
    workers = [worker for _, worker in sorted(state["workers"]["#map"], key=lambda pair: number(pair[0]))]
    return {
        "active": [number(worker["current"]) for worker in workers],
        "waiting": [number(worker["waitingFor"]) for worker in workers],
        "accepted": ids(state["accepted"]["#set"]),
        "done": ids(state["done"]["#set"]),
        "failed": ids(state["failed"]["#set"]),
        "queued": ids(state["shared"] + workers[0]["local"] + workers[1]["local"]),
    }


FIXTURE = Fixture(
    spec="crates/fraktor-actor-adaptor-std/specs/std_fork_join_executor.qnt",
    out="crates/fraktor-actor-adaptor-std/tests/std_fork_join_executor_traces.json",
    main="std_fork_join_executor_chain",
    runs=(
        "fifoForkJoinChainTest",
        "scanRaceReplayTest",
        "closeWhileParkedReplayTest",
        "closeRaceReplayTest",
        "discardAtCloseReplayTest",
        "discardAtPanicReplayTest",
        "disableStealingReplayTest",
        "ignoreProductionQuotaReplayTest",
        "skipLastRecheckReplayTest",
        "readCloseAfterScanReplayTest",
        "registerIgnoresCloseReplayTest",
        "closeWakesNobodyReplayTest",
    ),
    fields=("s", "replay"),
    project=observed,
)
