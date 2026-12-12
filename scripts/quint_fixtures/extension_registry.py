# SPDX-License-Identifier: Apache-2.0
"""Named extension registry runs and their negative controls (#1549, #2532)."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-actor/specs/extension_registry.qnt",
    out="crates/fraktor-actor-kernel/tests/extension_registry_traces.json",
    runs=(
        "concurrentRegistrationTest",
        "failedRegistrationTest",
        "concurrentLookupTest",
        "concurrentMembershipTest",
        "anonymousRegistrationTest",
        "anonymousWaiterWithNamedOwnerTest",
        "unwoundRegistrationTest",
        "timedOutRegistrationTest",
        "reenteredRegistrationTest",
        "reentryFailureWakesWaiterTest",
        "reentryFailureSurvivesUnwindTest",
        "classicAgainstWeakTest",
        "weakAgainstClassicTest",
        "noWaitSignalTest",
        "localCoordinatorRegistrationTest",
        "foreignCoordinatorRegistrationTest",
        "autoloadLibraryTest",
        "autoloadListedTest",
        "duplicateStartupTest",
        "listedStartupFailureTest",
        "libraryStartupFailureTest",
    ),
    fields=("state",),
    mutants=(
        Mutant(
            "duplicate_factory",
            ((
                'contender: reply(state.registry.entry, "register"),',
                'factories: state.registry.factories + 1,\n      contender: reply(state.registry.entry, "register"),',
            ),),
            ("concurrentRegistrationTest",),
        ),
        Mutant(
            "retry_failed_factory",
            ((
                "state' = { ...state, registry: { ...state.registry, observed: reply(state.registry.entry, request) } },",
                'val retry = request == "register" and match state.registry.entry {\n'
                "      | Failed(_) => true\n"
                "      | _ => false\n"
                "    }\n"
                "    state' = { ...state, registry: { ...state.registry,\n"
                "      factories: if (retry) state.registry.factories + 1 else state.registry.factories,\n"
                "      observed: if (retry) InitError(state.registry.factories + 1) else reply(state.registry.entry, request),\n"
                "    } },",
            ),),
            ("failedRegistrationTest",),
        ),
        Mutant(
            "duplicate_startup",
            (("countId(attempted, 2) > 0 or countId(attempted, id) > 0", "countId(attempted, 2) > 0"),),
            ("duplicateStartupTest",),
        ),
        Mutant(
            "skip_startup_termination",
            (("terminated: failed", "terminated: false"),),
            ("listedStartupFailureTest", "libraryStartupFailureTest"),
        ),
        Mutant(
            "reject_anonymous_waiter",
            (('val waits = mayWait(state.registry.entry, caller)',
              'val waits = mayWait(state.registry.entry, caller) and caller != "anonymous"'),),
            ("anonymousRegistrationTest",),
            (("anonymousRegistrationTest", ("resolve",)),),
            ("distinctCallersWait", "queue"),
        ),
        Mutant(
            "ignore_context_id",
            (("| KnownWeak(id) => owner == KnownWeak(id)",
              "| KnownWeak(_) => owner != Classic and owner != AnonymousWeak"),),
            ("concurrentRegistrationTest",),
            (("concurrentRegistrationTest", ("resolve",)),),
            ("distinctCallersWait", "queue"),
        ),
        Mutant(
            "keep_unwound_reservation",
            (("finish(Failed(0), Unwound)", "finish(state.registry.entry, Unwound)"),),
            ("unwoundRegistrationTest",),
            (("unwoundRegistrationTest", ('call("register")',)),),
            ("unpublishedWhileCreating", "unwind"),
        ),
        Mutant(
            "skip_unwind_notification",
            (("queued: notified(state.registry.queued),",
              "queued: if (owner == Unwound) state.registry.queued else notified(state.registry.queued),"),),
            ("unwoundRegistrationTest",),
            (("unwoundRegistrationTest", ("resolve",)),),
            ("completionNotifiesWaiter", "unwind"),
        ),
        Mutant(
            "skip_reentry_notification",
            (("val queued = if (fails) notified(state.registry.queued) else state.registry.queued",
              "val queued = state.registry.queued"),),
            ("reentryFailureWakesWaiterTest",),
            (("reentryFailureWakesWaiterTest", ("resolve",)),),
            ("completionNotifiesWaiter", "reenter"),
        ),
        Mutant(
            "overwrite_reentry_failure",
            (("entry: if (saved) state.registry.entry else entry,",
              "entry: if (saved and owner != Instance(state.registry.factories)) state.registry.entry else entry,"),),
            ("reentryFailureWakesWaiterTest",),
            (),
            ("reentryFailureIsRetained", "complete"),
        ),
        Mutant(
            "accept_foreign_coordinator",
            (("val entry = if (owned) Ready(1) else Failed(coordinatorSystemMismatch)",
              "val entry = Ready(1)"),),
            ("foreignCoordinatorRegistrationTest",),
            (),
            ("coordinatorOwnership", "registerCoordinator"),
        ),
    ),
)
