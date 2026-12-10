"""The fixture of crates/fraktor-actor/specs/pool_drain_idle.qnt (#2242).

Every positive run of the spec. Each mutant starts the spec in one of the
broken modes (`ignoreInFlight`, `ignoreDeferred`, `ignoreEpoch`) and stops at
the `callerCheckDrain` step where the broken mode returns `Idle` early.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "fixedWaitsForInFlightWorkerTest",
    "fixedRedrivesWhenWorkerFinishesBetweenRunEndAndCheckTest",
    "fixedWaitsForDeferredCompletionTest",
)

FIELDS = (
    "queueLen",
    "inFlight",
    "deferred",
    "completedEpoch",
    "observedEpoch",
    "hasDriven",
    "terminateRequested",
    "terminateStarted",
    "terminationCompleted",
    "callerReturned",
    "lastAction",
    "lastDecision",
)


def project(_field: str, value: object) -> object:
    """Convert ITF `#bigint` integers to plain JSON ints."""
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = actor_fixture(
    "pool_drain_idle",
    runs=RUNS,
    fields=FIELDS,
    project=project,
    mutants=(
        Mutant(
            "IgnoreInFlight",
            (
                ('action init = initWith("fixed")', 'action init = initWith("ignoreInFlight")'),
                (
                    "\n      .then(workerFinishInternal)\n      .then(callerRunEnd)\n      .then(callerCheckDrain)",
                    "",
                ),
            ),
            ("fixedWaitsForInFlightWorkerTest",),
        ),
        Mutant(
            "IgnoreDeferred",
            (
                ('action init = initWith("fixed")', 'action init = initWith("ignoreDeferred")'),
                (
                    "\n      .then(workerCompleteDeferred)\n      .then(callerRunEnd)\n      .then(callerCheckDrain)",
                    "",
                ),
            ),
            ("fixedWaitsForDeferredCompletionTest",),
        ),
        Mutant(
            "IgnoreEpoch",
            (
                ('action init = initWith("fixed")', 'action init = initWith("ignoreEpoch")'),
                (
                    '.expect(not(callerReturned) and lastDecision == "Redrive" and invariant)\n      .then(callerRunEnd)\n      .then(callerCheckDrain)',
                    "",
                ),
            ),
            ("fixedRedrivesWhenWorkerFinishesBetweenRunEndAndCheckTest",),
        ),
    ),
)
