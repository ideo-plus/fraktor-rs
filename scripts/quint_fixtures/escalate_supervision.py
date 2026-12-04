"""The fixture of crates/fraktor-actor/specs/escalate_supervision.qnt."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

MUTANTS = {"escalationIsPublishedOnlyWhereItIsDecidedTest": ("publish_before_escalate", "PublishBeforeEscalate"),
                    "anEscalatedFailureKeepsTheChildsCauseTest": ("wrap_escalated_cause", "WrapEscalatedCause"),
                    "theUserHookRunsForEveryTopLevelEndTest": ("no_user_hook", "NoUserHook")}


FIXTURE = Fixture(  # Each mutant is the code before #631 for the bug its run names.
    spec="crates/fraktor-actor/specs/escalate_supervision.qnt",
    out="crates/fraktor-actor/tests/escalate_supervision_traces.json",
    runs=(*MUTANTS, "aThrowingUserDeciderStopsTheUserGuardianTest"), fields=("observed",),
    mutants=tuple(Mutant(name, (("action init = initWith(Fixed)", f"action init = initWith({mode})"),), (run,))
                  for run, (name, mode) in MUTANTS.items()),
)
