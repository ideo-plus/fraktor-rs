"""The fixture of crates/fraktor-actor-typed/specs/actor_context_timers.qnt (#1335)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, list):
        return [project(_field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/actor_context_timers.qnt",
    out="crates/fraktor-testkit-typed/tests/testkit/actor_context_timers_traces.json",
    runs=(
        "singleTimerDeactivatesOnSendTest",
        "periodicTimerStaysActiveAndOverridesTest",
        "cancelInactiveIsNoopTest",
        "cancelAllAndScheduleOnceTest",
    ),
    fields=(
        "k1Mode",
        "k2Mode",
        "activeCount",
        "deliveredCount",
        "effects",
        "lastKey",
        "lastMode",
    ),
    project=project,
    mutants=(
        # A broken sendTimer that leaves a SingleMode timer active after firing.
        Mutant(
            "single_timer_stays_active",
            (
                (
                    "val deactivates = m == 1",
                    "val deactivates = false",
                ),
            ),
            runs=("singleTimerDeactivatesOnSendTest",),
        ),
        # A broken cancelTimer that emits TimerCancelled even when inactive.
        Mutant(
            "cancel_inactive_emits_effect",
            (
                (
                    'effects\' = if (wasActive) effects.append(if (key == "k1") "TimerCancelled:k1" else "TimerCancelled:k2") else effects,',
                    'effects\' = effects.append(if (key == "k1") "TimerCancelled:k1" else "TimerCancelled:k2"),',
                ),
            ),
            runs=("cancelInactiveIsNoopTest",),
        ),
    ),
)
