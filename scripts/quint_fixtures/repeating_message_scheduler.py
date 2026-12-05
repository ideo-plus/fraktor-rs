"""Fixtures for repeating message delivery to a stopped actor."""

from quint_fixtures import Mutant, actor_fixture


DROPPED_HANDLE_RUNS = ("fixedDelayDroppedHandleTest", "fixedRateDroppedHandleTest")

FIXTURE = actor_fixture(
    "repeating_message_scheduler",
    runs=(*DROPPED_HANDLE_RUNS, "explicitCancellationTest"),
    fields=("s",),
    project=lambda _, state: {key: state[key] for key in ("rate", "deliveries")},
    mutants=(Mutant(
        "requires_retained_handle",
        (("pending: s.pending and not(s.terminated)",
          "pending: s.pending and (not(s.terminated) or not(s.retained))"),),
        runs=DROPPED_HANDLE_RUNS,
    ),),
)
