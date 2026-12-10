# SPDX-License-Identifier: Apache-2.0
"""Named Pekko extension registry runs and their negative controls (#1549)."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "extension_registry",
    runs=(
        "concurrentRegistrationTest",
        "failedRegistrationTest",
        "concurrentLookupTest",
        "concurrentMembershipTest",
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
                "contender: reply(state.registry.entry, state.registry.queued),",
                'factories: if (state.registry.queued == "register") state.registry.factories + 1 '
                'else state.registry.factories,\n      '
                "contender: reply(state.registry.entry, state.registry.queued),",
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
    ),
)
