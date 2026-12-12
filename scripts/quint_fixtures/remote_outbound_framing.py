# SPDX-License-Identifier: Apache-2.0
"""Replay writes to the Artery transport port with configured lane limits."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_outbound_framing.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_outbound_framing_traces.json",
    runs=("outboundLimitAndContinuationTest",),
    fields=("outbound",),
    mutants=(Mutant(name="write_oversize", edits=(), runs=("bugWriteOversizeFrameTest",)),),
    project=project_stream_value,
)
