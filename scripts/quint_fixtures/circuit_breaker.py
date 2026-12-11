"""The fixture of crates/fraktor-actor/specs/circuit_breaker.qnt (#1775).

Every positive run of the spec. Each mutant is one of the spec's own bug
modes: its run breaks the invariant it names, and the Rust replay must reject it.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "circuit_breaker",
    runs=(
        "tripsAtMaxFailuresTest",
        "successResetsCountTest",
        "definedVerdictTest",
        "zeroCallTimeoutIgnoresDefinitionTest",
        "halfOpenSingleProbeTest",
        "halfOpenProbeFailureReopensTest",
        "callTimeoutCountsFailureTest",
        "staleClosedFailureWhileOpenTest",
        "droppedProbeTimesOutTest",
        "staleProbeClosesLaterEpochTest",
        "backoffGrowsBelowMaxTest",
        "reentrantFailBeforeSuccessTest",
        "reentrantFailInClosedTest",
        "refusedCallTimerSkipsBodyTest",
        "refusedResetStaysOpenTest",
        "laterResetRefusedTest",
        "backoffOverflowKeepsResetTest",
        "reentrantSucceedAfterTimedFailureTest",
        "reentrantSucceedBeforeUntimedFailureTest",
        "stalledOpeningTest",
    ),
    fields=("cb",),
    mutants=(
        Mutant("probe_twice", (), ("bugProbeTwiceTest",)),
        Mutant("keep_count_on_close", (), ("bugKeepCountOnCloseTest",)),
        Mutant("double_settle", (), ("bugDoubleSettleTest",)),
        Mutant("drop_cancels_timer", (), ("bugDropCancelsTimerTest",)),
        Mutant("arms_refused_reset", (), ("bugArmsRefusedResetTest",)),
        Mutant("notifies_quiet_open", (), ("bugNotifiesQuietOpenTest",)),
        Mutant("notifies_failure_first", (), ("bugNotifiesFailureFirstTest",)),
        Mutant("stamps_before_transition", (), ("bugStampsBeforeTransitionTest",)),
    ),
)
