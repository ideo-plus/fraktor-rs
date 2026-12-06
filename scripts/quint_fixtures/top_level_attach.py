"""The fixture of crates/fraktor-actor/specs/top_level_attach.qnt."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "top_level_attach",
    runs=(
        "startsInTheGuardianTurnTest",
        "queueFailureReturnsTheHandleTest",
        "queueFailureFailsInitializationTest",
        "poolStartsInTheGuardianTurnTest",
        "routeeRefusalReturnsTheHandleTest",
        "routeeRefusalFailsTheGuardianTest",
        "systemStartsInTheGuardianTurnTest",
        "systemQueueFailureReturnsTheHandleTest",
        "systemQueueFailureFailsInitializationTest",
        "systemRouteeRefusalFailsTheGuardianTest",
    ),
    fields=("obs",),
    mutants=(
        Mutant(
            "refuse_queue",
            (("attachUsing(fails, Fixed)", "attachUsing(fails, RefuseQueue)"),),
            ("queueFailureReturnsTheHandleTest",),
        ),
        Mutant(
            "refuse_pool",
            (("attachPoolUsing(refused, Fixed)", "attachPoolUsing(refused, RefusePool)"),),
            ("routeeRefusalReturnsTheHandleTest",),
        ),
        Mutant(
            "refuse_system_queue",
            (("attachSystemUsing(fails, Fixed)", "attachSystemUsing(fails, RefuseQueue)"),),
            ("systemQueueFailureReturnsTheHandleTest",),
        ),
    ),
)
