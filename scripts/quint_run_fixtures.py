"""Regenerates the fixtures that replay named Quint runs in Rust integration tests (#739).

`quint test --out-itf` writes the states of each run but not the action that
led to each state. This script reads the action list from the run's own
`.then(...)` chain in the spec and stores it next to each state, so a replay
knows which input to drive. Each fixture maps a run to its states, in order;
state 0 is the run's first action (its `init`), and every state keeps the
action that produced it under `action` and the spec variables the replay
reads, in ITF encoding.

A fixture can also name mutants: one textual change each to a copy of the
spec. The same runs of each mutant go to `<fixture>_<mutant>_traces.json`, so
the replay can show that the real implementation rejects them. A mutant's copy
of the spec has no `.expect(...)`: a broken mode fails what a run expects, and
`quint test` writes no state after a failed `expect`.

    python3 scripts/quint_run_fixtures.py                 # rewrite every fixture
    python3 scripts/quint_run_fixtures.py --check         # fail if one differs
    python3 scripts/quint_run_fixtures.py system_termination   # only this one

The quint is the one pinned in package-lock.json (node_modules/.bin/quint).
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent.parent
SEED = "0x739"


@dataclass(frozen=True)
class Fixture:
    spec: str
    out: str
    runs: tuple[str, ...]
    fields: tuple[str, ...]
    # (name, text, replacement, runs); the runs default to all of `runs`.
    mutants: tuple[tuple[str, str, str, tuple[str, ...]], ...] = ()
    # Keeps the parts of a field the replay reads, to keep the fixture small.
    project: Callable[[str, object], object] | None = None

    def outputs(self) -> list[tuple[Path, str, tuple[str, ...], str | None]]:
        """Each fixture file with its spec source, its runs, and, for a mutant, its name."""
        source = (ROOT / self.spec).read_text()
        files = [(ROOT / self.out, source, self.runs, None)]
        for name, before, after, runs in self.mutants:
            if source.count(before) != 1:
                raise SystemExit(f"mutant {name} of {self.spec} must match exactly once")
            out = ROOT / self.out.replace("_traces.json", f"_{name}_traces.json")
            files.append((out, without_expects(source.replace(before, after, 1)), runs or self.runs, name))
        return files


ACTOR_TERMINATION_RUNS = (
    "aWatchingParentLearnsOfItsChildFirstTest",
    "anEscalatedStartFailureIsRetriedAfterTheParentRestartTest",
    "aParentsRestartRecreatesTheChildrenItKeepsTest",
    "aResumeAnswersThePerpetratorsFailureTest",
    "aKilledGuardianStopsEveryActorTest",
    "aFailingGuardianDeciderStopsTheGuardianTest",
    "noTopLevelActorStartsUnderADownGuardianTest",
    "aPanickingPreRestartStillRestartsTest",
    "aTopLevelActorTellsTheGuardianWhenItsDeciderFailsTest",
    "aPanickingPreRestartDoesNotSkipTheNextPreRestartTest",
    # These leave system messages pending before an input, so the replay
    # steps the actors one run at a time.
    "aChildStoppedFromOutsideIsNotWaitedForTest",
    "aChildStoppedByADecisionIsWaitedForTest",
    "aFailedStartStoppedFromOutsideIsCreatedAgainTest",
    "aStuckParentStoppedAgainEndsTest",
)
ACTOR_TERMINATION_INIT = "action initWith(md: Mode, afo: bool): bool = initWithRoot(md, afo, false)"
ACTOR_FIELDS = ("phase", "inc", "inst", "instance", "postStops", "restarts", "preRestarts", "children", "sys", "stash")


def project_actor_termination(world: dict) -> dict:
    """The parts of `w` the replay of actor_termination reads."""
    actors = [[name, {field: actor[field] for field in ACTOR_FIELDS}] for name, actor in world["actors"]["#map"]]
    kept = {field: world[field] for field in ("rootChildren", "guardianDown", "fnRoot")}
    # The notices are keyed by a record, which a Rust map cannot take as a key.
    notices = [{"#tup": [ref["name"], ref["inc"], count]} for ref, count in world["notices"]["#map"]]
    return {"actors": {"#map": actors}, "notices": notices, **kept}


FIXTURES = {
    "test_fsm_ref_decision": Fixture(
        spec="crates/fraktor-actor/specs/test_fsm_ref_decision.qnt",
        out="crates/fraktor-actor/tests/fixtures/test_fsm_ref_decision/queued_restart_traces.json",
        runs=("queuedRestartLetsDirectCallsFinishTest",),
        fields=("decisions", "machine", "observed", "lastCall"),
    ),
    "system_termination": Fixture(
        spec="crates/fraktor-actor/specs/system_termination.qnt",
        out="crates/fraktor-actor/tests/system_termination_traces.json",
        runs=(
            "individualTest",
            "ordinaryTest",
            "terminationHooksTest",
            "hookDiedBeforeUserTest",
            "duplicateHookRegistrationTest",
        ),
        fields=("requested", "log", "hooks", "sgPhase"),
        # postStop no longer reaches the function ref: it is closed first.
        mutants=(("no_handler", 'log.append("postStop").append("handler")', 'log.append("postStop")', ()),),
    ),
    # The runs from `init` that leave nothing pending before each input and at
    # the end, so the system can run until idle between inputs.
    "actor_termination": Fixture(
        spec="crates/fraktor-actor/specs/actor_termination.qnt",
        out="crates/fraktor-actor/tests/actor_termination_traces.json",
        runs=ACTOR_TERMINATION_RUNS,
        fields=("w",),
        project=lambda field, value: project_actor_termination(value),
        mutants=tuple(
            (name, ACTOR_TERMINATION_INIT, ACTOR_TERMINATION_INIT.replace("initWithRoot(md,", f"initWithRoot({mode},"),
             runs)
            for name, mode, runs in (
                ("notify_before_post_stop", "NotifyBeforePostStop",
                 ("aWatchingParentLearnsOfItsChildFirstTest", "aFailingGuardianDeciderStopsTheGuardianTest")),
                ("notify_twice", "NotifyTwice",
                 ("aWatchingParentLearnsOfItsChildFirstTest", "aKilledGuardianStopsEveryActorTest",
                  "aFailingGuardianDeciderStopsTheGuardianTest")),
                ("ignore_undecided_recreate", "IgnoreUndecidedRecreate",
                 ("anEscalatedStartFailureIsRetriedAfterTheParentRestartTest",)),
                ("no_survivor_recreate", "NoSurvivorRecreate", ("aParentsRestartRecreatesTheChildrenItKeepsTest",)),
                ("guardian_keeps_spawning", "GuardianKeepsSpawning", ("noTopLevelActorStartsUnderADownGuardianTest",)),
                ("guardian_ignores_failure", "GuardianIgnoresFailure", ("aFailingGuardianDeciderStopsTheGuardianTest",)),
                ("pre_restart_panic_aborts", "PreRestartPanicAborts", ("aPanickingPreRestartStillRestartsTest",)),
                ("pre_restart_panic_fatal", "PreRestartPanicFatal",
                 ("aPanickingPreRestartDoesNotSkipTheNextPreRestartTest",)),
                ("stash_while_terminating", "StashWhileTerminating",
                 ("aFailedStartStoppedFromOutsideIsCreatedAgainTest",)),
                # A mode whose break disables a step of every replayed run
                # gives its own run, which starts in that mode.
                ("untold_escalation", "UntoldEscalation", ("untoldEscalationLeavesTheParentSuspendedTest",)),
                ("mark_any_stop", "MarkAnyStop", ("markAnyStopWaitsForAChildStoppedFromOutsideTest",)),
                ("unmarked_stop_decision", "UnmarkedStopDecision",
                 ("unmarkedStopDecisionRestartsBeforeTheStoppedChildHasGoneTest",)),
                ("restart_while_terminating", "RestartWhileTerminating",
                 ("restartWhileTerminatingRestartsAStoppingChildTest",)),
                ("no_restop_while_terminating", "NoRestopWhileTerminating",
                 ("noRestopWhileTerminatingLeavesTheStuckParentTest",)),
            )
        ),
    ),
    # The runs from `init` whose failures the parent decides at once.
    "post_restart_supervision": Fixture(
        spec="crates/fraktor-actor/specs/post_restart_supervision.qnt",
        out="crates/fraktor-actor/tests/post_restart_supervision_traces.json",
        runs=(
            "theDefaultParentStopsTheInstalledInstanceTest",
            "customRestartUsesTheSameUidAndSkipsTheFailedInstanceHookTest",
            "retryBudgetExhaustionStopsTheCurrentInstanceTest",
            "fatalSurvivesSuccessAndNextReceiveFailureTest",
            "preRestartPanicDoesNotSetFatalTest",
            "inlinePanicResumesFatalChildWithTheChildFailureAsCauseTest",
            "causedResumeForANonfatalInstanceOnlyUnsuspendsTest",
        ),
        fields=("w",),
        # Each mutant runs `init` in one of the spec's broken modes, for the
        # runs whose hooks or instance that mode changes.
        mutants=tuple(
            (name, "action init = initWith(Fixed)", f"action init = initWith({mode})", runs)
            for name, mode, runs in (
                ("clears_fatal", "ClearsFatalOnSuccess", ("fatalSurvivesSuccessAndNextReceiveFailureTest",)),
                ("overwrites_fatal", "OverwritesFatalOnFailure", ("fatalSurvivesSuccessAndNextReceiveFailureTest",)),
                ("skips_final_hook", "SkipsFinalHook",
                 ("theDefaultParentStopsTheInstalledInstanceTest", "retryBudgetExhaustionStopsTheCurrentInstanceTest")),
                ("resumes_fatal_without_restart", "ResumesFatalWithoutRestart",
                 ("inlinePanicResumesFatalChildWithTheChildFailureAsCauseTest",)),
            )
        ),
    ),
    # currentOrderTest is the model's own record of the order before #323; the
    # replay must reject it.
    "mailbox_close_drain": Fixture(
        spec="crates/fraktor-actor/specs/mailbox_close_drain.qnt",
        out="crates/fraktor-actor/tests/mailbox_close_drain_traces.json",
        runs=("sameDrainTest", "twoListsAndClosedSendTest", "nonFatalHookTest", "childWaitTest", "currentOrderTest"),
        fields=("s",),
    ),
    # The runs from `init` that end with nothing left to deliver. The broken
    # modes that keep these runs executable are the mutants.
    "death_watch": Fixture(
        spec="crates/fraktor-actor/specs/death_watch.qnt",
        out="crates/fraktor-actor/tests/death_watch_traces.json",
        runs=("closedWatchWitnessTest", "parentT4WitnessTest", "parentNotWatchingWitnessTest"),
        fields=("phase", "watching", "childHeld", "delivered", "deadLetters"),
        mutants=(
            ("ignore_dwn_if_not_watching", "action init = initWith(Ok)", "action init = initWith(IgnoreDWNIfNotWatching)",
             ("parentNotWatchingWitnessTest",)),
        ),
    ),
}


def run_body(source: str, run: str) -> str:
    match = re.search(rf"\brun\s+{re.escape(run)}\s*=", source)
    if match is None:
        raise SystemExit(f"run {run} not found")
    rest = source[match.end():]
    end = re.search(r"\n\s*(run|val|def|pure|action|var|type|temporal)\b|\n}", rest)
    return rest[: end.start()] if end else rest


def balanced(text: str, start: int) -> int:
    """Returns the index just past the parenthesis that closes text[start]."""
    depth = 0
    for index in range(start, len(text)):
        if text[index] == "(":
            depth += 1
        elif text[index] == ")":
            depth -= 1
            if depth == 0:
                return index + 1
    raise SystemExit(f"unbalanced parentheses in {text!r}")


def without_expects(source: str) -> str:
    """`source` without the `.expect(...)` of its runs."""
    kept = []
    while (at := source.find(".expect(")) >= 0:
        kept.append(source[:at])
        source = source[balanced(source, at + len(".expect")):]
    return "".join(kept) + source


def actions(source: str, run: str) -> list[str]:
    """The run's first action and each `.then(...)` argument, in order."""
    body = " ".join(run_body(source, run).split())
    first = re.match(r"\s*([A-Za-z_][A-Za-z0-9_]*(?:\([^()]*\))?)", body)
    if first is None:
        raise SystemExit(f"run {run} does not start with an action")
    found = [first.group(1)]
    position = first.end()
    while True:
        then = body.find(".then(", position)
        if then < 0:
            return found
        close = balanced(body, then + len(".then"))
        found.append(body[then + len(".then("): close - 1].strip())
        position = close


def generate(fixture: Fixture, source: str, runs: tuple[str, ...], mutant: str | None) -> str:
    with tempfile.TemporaryDirectory() as out:
        spec = Path(out, Path(fixture.spec).name)
        spec.write_text(source)
        subprocess.run(
            [str(ROOT / "node_modules/.bin/quint"), "test", f"--seed={SEED}", f"--out-itf={out}/{{test}}.itf.json",
             f"--match=^({'|'.join(runs)})$", str(spec)],
            cwd=ROOT, check=mutant is None, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL if mutant else None,
        )
        traces = {}
        for run in runs:
            states = json.loads(Path(out, f"{run}.itf.json").read_text())["states"]
            steps = actions(source, run)
            if len(steps) != len(states):
                raise SystemExit(f"{run}: {len(steps)} actions but {len(states)} states")
            rows = []
            for step, state in zip(steps, states):
                # A step that a run expects to fail (`.fail()`) leaves a state
                # with no variables; the state is the one before it.
                if not all(field in state for field in fixture.fields):
                    state = previous
                previous = state
                values = {field: state[field] for field in fixture.fields}
                if fixture.project:
                    values = {field: fixture.project(field, value) for field, value in values.items()}
                rows.append({"action": step, **values})
            traces[run] = rows
    lines = [f"{json.dumps(run)}:{json.dumps(states, separators=(',', ':'))}" for run, states in traces.items()]
    return "{\n" + ",\n".join(lines) + "\n}\n"


def main(argv: list[str]) -> int:
    check = "--check" in argv
    names = [arg for arg in argv if arg != "--check"] or list(FIXTURES)
    unknown = [name for name in names if name not in FIXTURES]
    if unknown:
        print(f"unknown fixture(s): {', '.join(unknown)}; known: {', '.join(FIXTURES)}", file=sys.stderr)
        return 2
    failed = False
    for name in names:
        fixture = FIXTURES[name]
        for path, source, runs, mutant in fixture.outputs():
            text = generate(fixture, source, runs, mutant)
            if check:
                if not path.exists() or path.read_text() != text:
                    print(f"{path.relative_to(ROOT)} differs from {fixture.spec}; rerun scripts/quint_run_fixtures.py {name}",
                          file=sys.stderr)
                    failed = True
            else:
                path.write_text(text)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
