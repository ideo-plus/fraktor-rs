"""The fixture of crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt."""

from __future__ import annotations

from quint_fixtures import Fixture

FIXTURE = Fixture(
    spec="crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt",
    out="crates/fraktor-actor/tests/mailbox_dead_letter_routing_traces.json",
    runs=("overflowAndRecoveryTest", "tellAfterStopTest", "droppedOverflowTest", "deferredStoppedTellTest"),
    fields=("s",),
)
