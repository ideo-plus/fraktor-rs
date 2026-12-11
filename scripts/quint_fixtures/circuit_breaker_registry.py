# SPDX-License-Identifier: Apache-2.0
"""Named circuit breaker replay and negative controls (#2279)."""

from quint_fixtures import Mutant, actor_fixture, project_stream_value


def project(_field: str, value: dict) -> dict:
    registry = project_stream_value("registry", value)
    report = registry["last"]
    entry = dict(registry["entries"]["#map"])[report["key"]]
    return {
        "phase": entry["phase"],
        "failures": entry["failures"],
        "returned": report["returned"],
        "notices": {field: report[field] for field in ("succeeded", "failed", "timedOut")},
        "settings": report["config"],
        "pending": registry["pending"],
        "dropped": registry["dropped"],
    }


FIXTURE = actor_fixture(
    "circuit_breaker_registry",
    runs=("sameIdSameSystemTest", "exceptionAllowlistTest", "droppedCallStillTimesOutTest"),
    fields=("registry",),
    project=project,
    mutants=(
        Mutant(
            "recreates_entry",
            (("if (old.creations == 0) {", "if (old.creations >= 0) {"),),
            ("sameIdSameSystemTest",),
            skips=(("sameIdSameSystemTest", ("resetTimerElapsed(0)",)),),
            violates=("oneInstancePerId", "lookup"),
        ),
        Mutant(
            "counts_allowed",
            (("or custom or not(matchesAllowlist(errorClass(kind), config.exceptions)))", "or custom or true)"),),
            ("exceptionAllowlistTest",),
            violates=("allowedDirectFailureCountsAsSuccess", "call"),
        ),
    ),
)
