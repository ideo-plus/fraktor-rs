# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/actor_ref_backpressure_source.qnt` (Source.actorRefWithBackpressure, #1898)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "actor_ref_backpressure_source",
    runs=(
        "emitAndAckEachElementTest",
        "secondElementBeforeAckFailsTest",
        "failureMessageFailsStageTest",
        "immediateCompletionTest",
        "noAckForElementsAfterCompletionTest",
        "drainWaitsForPendingPushTest",
        "reentrantTellAfterAckIsAcceptedTest",
        "cancelDropsPendingWithoutAckTest",
    ),
    fields=("s",),
    mutants=(
        Mutant(
            name="push_without_ack",
            edits=(('        acks: st.acks + 1, ackInFlight: true }', '        acks: st.acks, ackInFlight: true }'),),
            runs=("emitAndAckEachElementTest",),
        ),
    ),
)
