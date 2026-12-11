# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/io_zstd_decompression.qnt` (#1900)."""

from quint_fixtures import Mutant, stream_fixture


FIXTURE = stream_fixture(
    "io_zstd_decompression",
    runs=(
        "zstdFramesCompleteTest",
        "zstdTruncatedFrameFailsTest",
        "zstdPendingOutputDrainedAfterFinishTest",
        "zstdDecoderSetupFailureClosesContextTest",
    ),
    fields=("st",),
    mutants=(
        Mutant(
            name="zstd_truncation_completes",
            edits=(
                (
                    "zCompleted: zstdFinishDecision(st.zHasInput, st.zOutputPending, st.zFrameComplete, true) == 0,",
                    "zCompleted: zstdFinishDecision(st.zHasInput, st.zOutputPending, st.zFrameComplete, true) <= 1,",
                ),
                (
                    "zFailed: zstdFinishDecision(st.zHasInput, st.zOutputPending, st.zFrameComplete, true) == 1,",
                    "zFailed: false,",
                ),
            ),
            runs=("zstdTruncatedFrameFailsTest",),
        ),
        Mutant(
            name="stop_leaves_context_open",
            edits=(
                (
                    "st' = { ...st, zStopped: true, zCtxCloses: if (st.zCtxCloses == 0) 1 else st.zCtxCloses },",
                    "st' = { ...st, zStopped: true },",
                ),
            ),
            runs=("zstdFramesCompleteTest",),
        ),
    ),
)
