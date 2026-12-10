# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/fanout_routing.qnt` (#1891).

WireTap (`wireTapIgnoresTapCancelTest`, `bugWireTapCancelsMainTest`) is not implemented in
stage 5B-1 and stays out of the fixture until stage 5B-2 (#1891).
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/fanout_routing.qnt",
    out="crates/fraktor-stream-kernel/tests/fanout_routing_traces.json",
    runs=(
        "broadcastSyncPullPushTest",
        "broadcastNonEagerCancelContinuesTest",
        "balanceWaitForAllReleasesOnCancelTest",
        "partitionOobFailsStageTest",
    ),
    fields=(
        "out0Open",
        "out1Open",
        "out0Pulled",
        "out1Pulled",
        "inPulled",
        "stageState",
    ),
    mutants=(
        Mutant(
            name="bug_runs",
            edits=(),
            runs=(
                "bugBroadcastPullsWithOneMissingTest",
                "bugBroadcastIgnoresEagerCancelTest",
                "bugBalanceDropsWaitForAllTest",
            ),
        ),
        Mutant(
            name="pull_with_one_missing",
            edits=(
                (
                    "    out0EverPulled' = true,\n    out1EverPulled' = out1EverPulled,\n"
                    "    inPulled' = if (not(out1Open) or out1Pulled) true else inPulled,",
                    "    out0EverPulled' = true,\n    out1EverPulled' = out1EverPulled,\n"
                    "    inPulled' = true,",
                ),
            ),
            runs=("broadcastSyncPullPushTest",),
        ),
    ),
    project=project,
)
