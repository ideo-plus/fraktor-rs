"""The fixture of crates/fraktor-actor/specs/inline_ticket_permit.qnt."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "inline_ticket_permit",
    runs=(
        "crossSystemInlineTicketDefersAndDeliversTest",
        "sameSystemInlineTicketReusesTest",
        "freeSystemInlineTicketTakesTest",
        "unheldCallerWaitsTest",
    ),
    fields=("obs", "last", "delivered", "ticketRefused"),
    mutants=(
        Mutant(
            "no_defer",
            (("ticketCallUsing(t, s, true)", "ticketCallUsing(t, s, false)"),),
            ("crossSystemInlineTicketDefersAndDeliversTest",),
        ),
    ),
)
