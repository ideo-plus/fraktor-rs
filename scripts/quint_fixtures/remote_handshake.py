# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-remote-kernel/specs/remote_handshake.qnt` (#2404)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_handshake.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_handshake_traces.json",
    runs=(
        "firstPullSendsRequestTest",
        "waitAndRetryTest",
        "requestCompletesAndRespondsTest",
        "lateResponseCannotRestoreOldUidTest",
        "requestTimestampsTest",
        "requestAfterQuarantineRenewsTest",
        "responseFromLocalUidTouchesTest",
        "timeoutAndCancellationTest",
        "deadlineBeforeFirstPullTest",
        "injectThenDrainPendingTest",
        "idleLivenessProbeTest",
    ),
    fields=("association",),
    mutants=(
        Mutant(
            name="skip_known_peer_request",
            edits=(("action firstPull = firstPullWith(true)", "action firstPull = firstPullWith(false)"),),
            runs=("firstPullSendsRequestTest",),
        ),
        Mutant(
            name="restore_retired_uid",
            edits=(("action completeHandshake = completeWith(true, true)", "action completeHandshake = completeWith(false, true)"),),
            runs=("lateResponseCannotRestoreOldUidTest",),
        ),
        Mutant(
            name="keep_deadline",
            edits=(("action completeHandshake = completeWith(true, true)", "action completeHandshake = completeWith(true, false)"),),
            runs=("waitAndRetryTest",),
        ),
        Mutant(
            name="keep_deferred_at_timeout",
            edits=(("action timeout = timeoutWith(true)", "action timeout = timeoutWith(false)"),),
            runs=("timeoutAndCancellationTest",),
        ),
        Mutant(
            name="renew_every_registration",
            edits=((
                "action completeHandshake = completeWith(true, true)",
                "action completeHandshake = completeRenewing(true, true, true)",
            ),),
            runs=("requestTimestampsTest",),
        ),
        Mutant(
            name="skip_response_touch",
            edits=((
                "action receiveHandshake(message: Handshake, controlLane: bool): bool = receiveWith(message, controlLane, true)",
                "action receiveHandshake(message: Handshake, controlLane: bool): bool =\n"
                "    receiveTouching(message, controlLane, true, false)",
            ),),
            runs=("lateResponseCannotRestoreOldUidTest",),
        ),
    ),
    project=project_stream_value,
)
