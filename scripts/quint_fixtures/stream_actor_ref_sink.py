# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/actor_ref_sink.qnt` (Sink.actorRef / Sink.actorRefWithBackpressure, #1898)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "actor_ref_sink",
    runs=(
        "plainSinkForwardsThenCompletesTest",
        "plainSinkUpstreamFailureSendsFailureTest",
        "targetTerminationCancelsStreamTest",
        "backpressureSendsOnlyOnAckTest",
        "fullBufferRepullsOnAckTest",
        "otherMessagesIgnoredTest",
        "anyMessageCountsAsAckWithoutAckMessageTest",
        "abruptTerminationSignalsFailureOnceTest",
        "zeroInputBufferRejectedTest",
    ),
    fields=("s",),
    mutants=(
        Mutant(
            name="other_counts_as_ack",
            edits=(('(m == STAGE_ACK or not(st.ackConfigured))', '(m == STAGE_ACK or m == STAGE_OTHER)'),),
            runs=("otherMessagesIgnoredTest",),
        ),
    ),
)
