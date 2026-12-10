"""The fixture of crates/fraktor-actor-typed/specs/stash_unstash_failure.qnt (#1713)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def number(value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


def project(field: str, value: object) -> object:
    if field == "frames":
        return [number(frame["behavior"]) for frame in value]
    if isinstance(value, list):
        return [number(item) for item in value]
    return number(value)


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/stash_unstash_failure.qnt",
    out="crates/fraktor-testkit-typed/tests/stash_unstash_failure_traces.json",
    runs=(
        "failWhileUnstashingTest",
        "failInNestedUnstashTest",
        "failAfterNestedUnstashTest",
        "failAfterUnstashTest",
        "failWhileUnstashingRestartTest",
        "failInNestedUnstashRestartTest",
        "failAfterUnstashRestartTest",
        "failByErrorWhileUnstashingTest",
        "failByErrorInNestedUnstashTest",
        "failByErrorWhileUnstashingRestartTest",
    ),
    fields=("frames", "handlers", "postStop", "preRestart"),
    project=project,
    mutants=(
        # Before #1713: the actor sends PostStop/PreRestart to the behavior it
        # ran when the delivery began, whatever the stash kept.
        Mutant(
            "ignores_the_kept_behavior",
            (
                (
                    "    val installed = if (kept != 0) kept else behavior",
                    "    val installed = behavior",
                ),
            ),
            runs=("failWhileUnstashingTest", "failWhileUnstashingRestartTest"),
        ),
        # Each unstash keeps its own behavior, so a failure in a nested
        # unstash reaches the innermost behavior instead of the outermost.
        Mutant(
            "keeps_the_innermost",
            (
                (
                    "    val keeps = kept == 0",
                    "    val keeps = true",
                ),
            ),
            runs=("failInNestedUnstashTest", "failInNestedUnstashRestartTest"),
        ),
        # #2195: forgetting `kept` when `try_unstash` returns `Err(ActorError)`
        # drops the active unstashed behavior and signals the outer behavior.
        Mutant(
            "forgets_kept_on_error",
            (
                (
                    "    val installedErr = if (kept != 0) kept else behavior",
                    "    val installedErr = behavior",
                ),
            ),
            runs=("failByErrorWhileUnstashingTest", "failByErrorWhileUnstashingRestartTest"),
        ),
    ),
)
