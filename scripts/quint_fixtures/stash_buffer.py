"""The fixture of crates/fraktor-actor-typed/specs/stash_buffer.qnt (#1200)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, list):
        return [project(_field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/stash_buffer.qnt",
    out="crates/fraktor-testkit-typed/tests/typed/stash_buffer_traces.json",
    runs=(
        "stashWhileUnstashingTest",
        "unstashAtMostTest",
        "clearWhileUnstashingTest",
        "stashAfterClearInCallTest",
        "enforceCapacityTest",
        "unstashSomeTest",
    ),
    fields=("buffer", "delivered", "overflows", "requested", "reactions"),
    project=project,
    mutants=(
        # A call that keeps taking while the buffer is not empty, so it also
        # takes what the behavior stashed during the call.
        Mutant(
            "takes_what_it_stashed",
            (
                (
                    "val start = { store: current, delivered: delivered, remaining: count, taken: 0 }",
                    "val start = { store: current, delivered: delivered, remaining: MaxSteps, taken: 0 }",
                ),
            ),
            runs=("stashWhileUnstashingTest",),
        ),
        # A clear during a call that does not stop the call from taking the
        # messages that were cleared.
        Mutant(
            "clear_misses_the_call",
            (
                (
                    'else if (reaction == "clear") empty(store)',
                    'else if (reaction == "clear") { ...empty(store), buffer: store.buffer }',
                ),
                (
                    'else if (reaction == "clearThenStash") add(empty(store))',
                    'else if (reaction == "clearThenStash") add({ ...empty(store), buffer: store.buffer })',
                ),
            ),
            runs=("clearWhileUnstashingTest", "stashAfterClearInCallTest"),
        ),
    ),
)
