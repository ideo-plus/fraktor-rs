# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/actor_ref_backpressure_source.qnt` (Source.actorRefWithBackpressure, #1898)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "actor_ref_backpressure_source",
    runs=(
        "ownedOutOfTypeElementFollowsDemandTest",
        "sharedOutOfTypeElementFollowsDemandTest",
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
            name="drop_owned_out_of_type",
            edits=((
                "  action handleOwnedOutOfType: bool = handleCurrent",
                "  action handleOwnedOutOfType: bool = s' = { ...settle(s), current: NO_MSG }",
            ),),
            runs=("ownedOutOfTypeElementFollowsDemandTest",),
        ),
        Mutant(
            name="drop_shared_out_of_type",
            edits=((
                "  action handleSharedOutOfType: bool = handleCurrent",
                "  action handleSharedOutOfType: bool = s' = { ...settle(s), current: NO_MSG }",
            ),),
            runs=("sharedOutOfTypeElementFollowsDemandTest",),
        ),
        Mutant(
            name="push_without_ack",
            edits=(('        acks: st.acks + 1, ackInFlight: true }', '        acks: st.acks, ackInFlight: true }'),),
            runs=("emitAndAckEachElementTest",),
        ),
        Mutant(
            name="ack_before_push",
            edits=(("[ISSUE_PUSH, SEND_ACK] else st.firstDispatch", "[SEND_ACK, ISSUE_PUSH] else st.firstDispatch"),),
            runs=("reentrantTellAfterAckIsAcceptedTest",),
        ),
    ),
)
