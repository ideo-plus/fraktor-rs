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
        "unwoundRegistrationTest",
        "timedOutRegistrationTest",
        "reenteredRegistrationTest",
        "classicAgainstWeakTest",
        "weakAgainstClassicTest",
        "noWaitSignalTest",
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
            "keep_unwound_reservation",
            (("finish(Failed(0), Unwound)", "finish(state.registry.entry, Unwound)"),),
            ("unwoundRegistrationTest",),
            (("unwoundRegistrationTest", ('call("register")',)),),
            ("unpublishedWhileCreating", "unwind"),
        ),
        Mutant(
            "skip_unwind_notification",
            (('queued: if (state.registry.queued == "waiting") "notified" else state.registry.queued,',
              'queued: if (state.registry.queued == "waiting" and owner != Unwound) "notified" else state.registry.queued,'),),
            ("unwoundRegistrationTest",),
            (("unwoundRegistrationTest", ("resolve",)),),
            ("completionNotifiesWaiter", "unwind"),
        ),
    ),
)
