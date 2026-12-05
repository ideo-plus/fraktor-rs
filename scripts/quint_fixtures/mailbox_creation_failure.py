"""The fixture of crates/fraktor-actor/specs/mailbox_creation_failure.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

TOP_LEVEL = ("topLevelTest",)

FIXTURE = actor_fixture("mailbox_creation_failure",
    runs=("childTest", "topLevelTest"),
    fields=("log",),
    mutants=(
        # Before #722 the queue factory's panic left the child's creation.
        Mutant("child_panics", (('log.append("child:refused:configuration")', 'log.append("child:panicked")'),),
            runs=("childTest",)),
        # Before #722 the panic reached the thread that called actor_of.
        Mutant("top_level_panics", (('log.append("top:created")', 'log.append("top:panicked")'),), runs=TOP_LEVEL),
        # Create ignores the waiting failure and runs the recipe.
        Mutant("runs_the_recipe", (('log\' = if (failurePending) log else log.append("started"),',
                                    'log\' = log.append("started"),'),), runs=TOP_LEVEL),
        # The failure is reported with the text of a recipe that threw.
        Mutant("creation_text", (
            ('log\' = log.append("error:ActorInitializationException:failure while creating ActorCell"),',
             'log\' = log.append("error:ActorInitializationException:exception during creation"),'),
        ), runs=TOP_LEVEL),
    ),
)
