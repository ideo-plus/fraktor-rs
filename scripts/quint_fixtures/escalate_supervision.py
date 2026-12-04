"""The fixture of crates/fraktor-actor/specs/escalate_supervision.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

MUTANTS = {"escalationIsPublishedOnlyWhereItIsDecidedTest": ("publish_before_escalate", "PublishBeforeEscalate"),
                    "anEscalatedFailureKeepsTheChildsCauseTest": ("wrap_escalated_cause", "WrapEscalatedCause"),
                    "theUserHookRunsForEveryTopLevelEndTest": ("no_user_hook", "NoUserHook")}


FIXTURE = actor_fixture("escalate_supervision",  # Each mutant is the code before #631 for the bug its run names.
    runs=(*MUTANTS, "aThrowingUserDeciderStopsTheUserGuardianTest"), fields=("observed",),
    mutants=tuple(Mutant(name, (("action init = initWith(Fixed)", f"action init = initWith({mode})"),), (run,))
                  for run, (name, mode) in MUTANTS.items()),
)
