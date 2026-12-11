# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/io_compression.qnt` (#1900)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture


FIXTURE = stream_fixture(
    "io_compression",
    runs=(
        "compressFinishEmitsFinalBlockTest",
        "cancelWithPendingFinalClosesOnceTest",
        "zstdSetupFailureClosesContextTest",
        "compressEmptyOutputPullsTest",
        "configuredSettingsTest",
    ),
    fields=("st",),
    mutants=(
        Mutant(
            name="empty_output_pushes",
            edits=(
                (
                    "encLastAnswer: if (compressedOutputPushes(0)) 1 else 2 },",
                    "encLastAnswer: if (compressedOutputPushes(0)) 1 else 1 },",
                ),
            ),
            runs=("compressEmptyOutputPullsTest",),
        ),
    ),
)
