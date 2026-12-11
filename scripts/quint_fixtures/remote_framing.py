# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-remote-kernel/specs/remote_framing.qnt` (#2404)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_framing.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_framing_traces.json",
    runs=(
        "connectionHeaderTest",
        "legacyAndCustomMagicTest",
        "rejectsWrongHeaderTest",
        "chunkedFramesTest",
        "frameLimitsTest",
        "endOfInputTest",
    ),
    fields=("connection",),
    mutants=(
        Mutant(
            name="unconfigured_magic",
            edits=(("readMagicWith(n, magic, true)", "readMagicWith(n, magic, false)"),),
            runs=("rejectsWrongHeaderTest",),
        ),
        Mutant(
            name="unknown_stream",
            edits=(("routeWith(lane, true)", "routeWith(lane, false)"),),
            runs=("rejectsWrongHeaderTest",),
        ),
        Mutant(
            name="large_limit",
            edits=(("readLengthWith(chunk, frameLimit(connection.lane))", "readLengthWith(chunk, largeMax)"),),
            runs=("frameLimitsTest",),
        ),
        Mutant(
            name="keep_input",
            edits=(("action endInput = endInputWith(true)", "action endInput = endInputWith(false)"),),
            runs=("endOfInputTest",),
        ),
    ),
    project=project_stream_value,
)
