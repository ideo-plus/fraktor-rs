"""The fixture of crates/fraktor-testkit/specs/test_probe_poison_pill.qnt (#1166)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-testkit/specs/test_probe_poison_pill.qnt",
    out="crates/fraktor-testkit/tests/test_probe_poison_pill_traces.json",
    runs=("poisonPillStopsTheWatchedProbeTest", "poisonPillStopsAnUnwatchedProbeTest"),
    fields=("running", "watched", "queued", "pillQueued", "terminated"),
    project=project,
    mutants=(
        # The behavior before #1166: the pill is queued as a message and the probe keeps running.
        Mutant("pill_is_a_message", (
            ("running' = false,", "running' = running,"),
            ("terminated' = if (running and watched) terminated + 1 else terminated,", "terminated' = terminated,"),
            ("pillQueued' = pillQueued,\n", "pillQueued' = (pillQueued or running),\n"),
        )),
    ),
)
