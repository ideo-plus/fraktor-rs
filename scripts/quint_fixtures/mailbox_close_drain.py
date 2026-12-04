"""The fixture of crates/fraktor-actor/specs/mailbox_close_drain.qnt."""

from __future__ import annotations

from quint_fixtures import Fixture

# currentOrderTest is the model's own record of the order before #323; the
# replay must reject it.
FIXTURE = Fixture(
    spec="crates/fraktor-actor/specs/mailbox_close_drain.qnt",
    out="crates/fraktor-actor/tests/mailbox_close_drain_traces.json",
    runs=("sameDrainTest", "twoListsAndClosedSendTest", "nonFatalHookTest", "childWaitTest", "currentOrderTest"),
    fields=("s",),
)
