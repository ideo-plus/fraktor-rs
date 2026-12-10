# SPDX-License-Identifier: Apache-2.0
"""Publisher observations from the fanout ring buffer model."""

from quint_fixtures import Fixture, Mutant, project_stream_value


FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/fanout_ring_buffer.qnt",
    out="crates/fraktor-stream-kernel/tests/fanout_publisher_traces.json",
    runs=(
        "fanoutPartialCancelAndLateSubscriberTest",
        "fanoutBothCursorsDrainAndLateSubWhileNonEmptyTest",
        "fanoutLastSubscriberCancelShutsDownTest",
        "fanoutTimeoutWarnTest",
        "fanoutTimeoutCancelTest",
        "fanoutUpstreamFailLateSubscriberTest",
        "fanoutRequestFromOnSubscribeTest",
    ),
    fields=("expectedUsed", "subCount", "stageState", "lateSubOutcome", "timeoutEvent", "duringSubscribeDeliveries"),
    mutants=(
        Mutant(
            name="late_failure_completes",
            edits=((
                "      lateSubOutcome' = if (canRegister) lateSubOutcome else if (stageState != 0) stageState else upstreamState,",
                "      lateSubOutcome' = if (canRegister) lateSubOutcome else 1,",
            ),),
            runs=("fanoutUpstreamFailLateSubscriberTest",),
        ),
        Mutant(
            name="reentrant_delivery",
            edits=((
                "    timeoutEvent' = timeoutEvent,\n    duringSubscribeDeliveries' = 0,",
                "    timeoutEvent' = timeoutEvent,\n    duringSubscribeDeliveries' = 1,",
            ),),
            runs=("fanoutRequestFromOnSubscribeTest",),
        ),
    ),
    project=project_stream_value,
)
