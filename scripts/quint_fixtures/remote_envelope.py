# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-remote-kernel/specs/remote_envelope.qnt` (#2404).

`literalAndCompressedHeadersTest` binds its wires in a block, which the run parser does not
read, and `bufferCopyTest` has no actions; `envelope_buffer_spec.rs` covers both.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_envelope.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_envelope_traces.json",
    runs=(
        "fixedOffsetsAndMixedTagsTest",
        "metadataAndDeferredInputTest",
        "rejectShortOrFutureHeaderTest",
        "protobufControlLayoutsTest",
        "rejectMalformedSectionsTest",
        "rejectNegativeLiteralLengthTest",
        "closeInFlightTest",
    ),
    fields=("decoder",),
    mutants=(
        Mutant(
            name="accept_future_version",
            edits=(("pure val highestVersion = 0", "pure val highestVersion = 1"),),
            runs=("rejectShortOrFutureHeaderTest",),
        ),
        Mutant(
            name="truncate_uid",
            edits=(("action decode = decodeWith(true, true, true)", "action decode = decodeWith(true, true, false)"),),
            runs=("fixedOffsetsAndMixedTagsTest",),
        ),
        Mutant(
            name="wrong_ack_layout",
            edits=(("    else Set(addressKey, varint(2))", "    else Set(addressKey, varint(3))"),),
            runs=("protobufControlLayoutsTest",),
        ),
        Mutant(
            name="accept_negative_literal",
            edits=(("pure val longestReadableLiteral = 32767", "pure val longestReadableLiteral = 65535"),),
            runs=("rejectNegativeLiteralLengthTest",),
        ),
        Mutant(
            name="keep_buffer",
            edits=(("action closeDecoder = closeWith(true)", "action closeDecoder = closeWith(false)"),),
            runs=("closeInFlightTest",),
        ),
    ),
    project=project_stream_value,
)
