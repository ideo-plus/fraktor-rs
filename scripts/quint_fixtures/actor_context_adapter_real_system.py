"""The fixture of crates/fraktor-actor-typed/specs/actor_context_adapter_real_system.qnt (#1942)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, list):
        return [project(_field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/actor_context_adapter_real_system.qnt",
    out="crates/fraktor-testkit-typed/tests/typed/actor_context_adapter_real_system_traces.json",
    runs=(
        "adapterReplaceAndUnhandledTest",
        "adapterDeadLetterAfterStopTest",
        "askReplyTimeoutAndImmediateFailuresTest",
    ),
    fields=(
        "actorAlive",
        "sharedRefCreated",
        "lastAdapted",
        "unhandledCount",
        "deadLetterCount",
        "askCount",
        "deliveredReplies",
        "deliveredTimeouts",
        "immediateFailures",
        "ignoredLateCompletions",
        "lastClass",
        "lastAskId",
    ),
    project=project,
    mutants=(
        # A broken registration that keeps the first adapter instead of replacing it.
        Mutant(
            "keeps_first_adapter",
            (
                (
                    'adapterA\' = if (cls == "A") nextFnId else adapterA,',
                    'adapterA\' = if (cls == "A" and adapterA == 0) nextFnId else adapterA,',
                ),
            ),
            runs=("adapterReplaceAndUnhandledTest",),
        ),
        # A broken ask that delivers a second reply even after completion.
        Mutant(
            "delivers_late_completion",
            (
                (
                    "deliveredReplies' = deliveredReplies,\n    deliveredTimeouts' = deliveredTimeouts,\n    immediateFailures' = immediateFailures,\n    ignoredLateCompletions' = ignoredLateCompletions + 1,",
                    "deliveredReplies' = deliveredReplies + 1,\n    deliveredTimeouts' = deliveredTimeouts,\n    immediateFailures' = immediateFailures,\n    ignoredLateCompletions' = ignoredLateCompletions,",
                ),
            ),
            runs=("askReplyTimeoutAndImmediateFailuresTest",),
        ),
    ),
)
