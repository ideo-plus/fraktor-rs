# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/stage_lifecycle.qnt`."""

from __future__ import annotations

from quint_fixtures import Fixture


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/stage_lifecycle.qnt",
    out="crates/fraktor-stream-kernel/tests/stage_lifecycle_traces.json",
    runs=(
        "normalPortCloseFinalizesStageTest",
        "keepGoingDelaysFinalizationUntilClearedTest",
        "completeStageClosesBothPortsAndFinalizesTest",
        "failStageClosesBothPortsAndMarksFailedTest",
    ),
    fields=(
        "started",
        "preStartCount",
        "postStopCount",
        "inPortClosed",
        "outPortClosed",
        "outPortFailed",
        "keepGoing",
        "finalized",
    ),
    project=project,
)
