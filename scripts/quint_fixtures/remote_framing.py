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
        "endAfterDeliveredFrameTest",
    ),
    fields=("connection",),
    mutants=(
        # The bug runs themselves: each takes the broken step, which the kernel refuses.
        Mutant(name="bug_emit_partial_frame", edits=(), runs=("bugEmitPartialFrameTest",)),
        Mutant(name="bug_read_during_emission", edits=(), runs=("bugReadDuringEmissionTest",)),
        Mutant(
            name="settle_at_length_only",
            edits=(("action finishEmit = finishEmitWith(true)", "action finishEmit = finishEmitWith(false)"),),
            runs=("endAfterDeliveredFrameTest",),
            violates=("endedInputSettles", "finishEmit"),
        ),
        Mutant(
            name="unconfigured_magic",
            edits=(("readMagicWith(n, magic, true)", "readMagicWith(n, magic, false)"),),
            runs=("rejectsWrongHeaderTest",),
            violates=("acceptedConnectionMagic", "readMagic"),
        ),
        Mutant(
            name="unknown_stream",
            edits=(("routeWith(lane, true)", "routeWith(lane, false)"),),
            runs=("rejectsWrongHeaderTest",),
            violates=("recognizedStream", "readStreamId"),
        ),
        Mutant(
            name="large_limit",
            edits=(("readLengthWith(chunk, frameLimit(connection.lane))", "readLengthWith(chunk, largeMax)"),),
            runs=("frameLimitsTest",),
            violates=("boundedFrame", "readLength"),
        ),
        Mutant(
            name="keep_input",
            edits=(("action endInput = endInputWith(true)", "action endInput = endInputWith(false)"),),
            runs=("endOfInputTest",),
            violates=("closedInputReleased", "endInput"),
        ),
    ),
    project=project_stream_value,
)
