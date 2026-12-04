"""Regenerates the fixtures that replay named Quint runs in Rust integration tests (#739).

`quint test --out-itf` writes the states of each run but not the action that
led to each state. This script reads the action list from the run's own
`.then(...)` chain in the spec and stores it next to each state, so a replay
knows which input to drive. Each fixture maps a run to its states, in order;
state 0 is the run's first action (its `init`), and every state keeps the
action that produced it under `action` and the spec variables the replay
reads, in ITF encoding.

A fixture can also name mutants: a copy of the spec with textual edits, each
of which must match exactly once. The same runs of each mutant go to
`<fixture>_<mutant>_traces.json`, so the replay can show that the real
implementation rejects them. A mutant's copy of the spec has no
`.expect(...)`: a broken mode fails what a run expects, and `quint test`
writes no state after a failed `expect`. Where the copy cannot take a step of
a run, the mutant names it as skipped; the copy's run is the same chain
without those steps, so it reaches the same inputs its own way.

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
class Mutant:
    name: str
    edits: tuple[tuple[str, str], ...]
    # The runs of the mutant; the default is all of the fixture's runs.
    runs: tuple[str, ...] = ()
    # (run, steps): the steps of that run the copy does not take.
    skips: tuple[tuple[str, tuple[str, ...]], ...] = ()

    def apply(self, spec: str, source: str) -> str:
        for before, after in self.edits:
            if source.count(before) != 1:
                raise SystemExit(f"mutant {self.name} of {spec} must match {before!r} exactly once")
            source = source.replace(before, after, 1)
        for run, steps in self.skips:
            start, end = run_span(source, run)
            body = source[start:end]
            for step in steps:
                if body.count(f".then({step})") != 1:
                    raise SystemExit(f"mutant {self.name}: {run} must take {step} exactly once")
                body = body.replace(f".then({step})", "", 1)
            source = source[:start] + body + source[end:]
        return source


@dataclass(frozen=True)
class Fixture:
    spec: str
    out: str
    runs: tuple[str, ...]
    fields: tuple[str, ...]
    mutants: tuple[Mutant, ...] = ()
    # Keeps the parts of a field the replay reads, to keep the fixture small.
    project: Callable[[str, object], object] | None = None

    def outputs(self) -> list[tuple[Path, str, tuple[str, ...], str | None]]:
        """Each fixture file with its spec source, its runs, and, for a mutant, its name."""
        source = (ROOT / self.spec).read_text()
        files = [(ROOT / self.out, source, self.runs, None)]
        for mutant in self.mutants:
            out = ROOT / self.out.replace("_traces.json", f"_{mutant.name}_traces.json")
            files.append((out, without_expects(mutant.apply(self.spec, source)), mutant.runs or self.runs, mutant.name))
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


# The order of the runs of system_termination.qnt after a failure of the root
# guardian or of /system, and the order its user_first_on_failure mutant takes.
SYSTEM_TERMINATION_FAILURE_ORDER = """    .then(finish("systemChild")).then(finish("system"))
    .then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(finish("root"))"""
SYSTEM_TERMINATION_USER_FIRST_ORDER = """    .then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(finish("systemChild")).then(finish("system")).then(finish("root"))"""
SYSTEM_TERMINATION_REVERSED = "callbacks.foldl([], (reversed, c) => [c].concat(reversed))"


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
            "hookDiedWhileWaitingTest",
            "duplicateHookRegistrationTest",
            "stopChildWhileWaitingTest",
            "systemFailureTest",
            "rootFailureTest",
        ),
        fields=("requested", "log", "hooks", "dead", "sgPhase", "outcome"),
        mutants=(
            # postStop no longer reaches the function ref: it is closed first.
            Mutant("no_handler", (('log.append("postStop").append("handler")', 'log.append("postStop")'),)),
            # The system ends its actors without their postStop (#271); the
            # leaf's function ref closes with it, unanswered.
            Mutant(
                "no_post_stop",
                (("requested != Idle, not(hookRan),", "requested == Individual, not(hookRan),"),
                 ("requested != Idle, hookRan, not(closed),", "requested != Idle, hookRan or requested == System, not(closed),")),
                ("ordinaryTest", "terminationHooksTest"),
                (("ordinaryTest", ("postStop",)), ("terminationHooksTest", ("postStop",))),
            ),
            # The system guardian stops as soon as /user has ended, without
            # telling the hooks or waiting for them (#481); the hooks are left
            # unanswered, so the copy ends with no release.
            Mutant(
                "no_wait",
                (('sgPhase\' = if (hooks.size() == 0) "stopped" else "terminating",', 'sgPhase\' = "stopped",'),),
                ("terminationHooksTest",),
                (("terminationHooksTest", ('hookFinish("hookA")', 'hookFinish("hookB")', "completeSgHooks")),),
            ),
            # A hook that stops before /user ends stays registered (#481): the
            # system guardian waits for it at the end, and never stops.
            Mutant(
                "dead_hook_kept",
                (('sgPhase == "active",\n    hooks.contains(h),\n    hooks\' = hooks.exclude(Set(h)),',
                  'sgPhase == "active",\n    hooks.contains(h),\n    hooks\' = hooks,'),),
                ("hookDiedBeforeUserTest",),
                (("hookDiedBeforeUserTest", ("completeSgHooks", 'finish("systemChild")', 'finish("system")',
                                             'finish("root")', "runCallbacks", "completeWhenTerminated")),),
            ),
            # The system guardian ignores a hook that stops while it waits for
            # the hooks (#936): it keeps waiting for that hook, and never stops.
            Mutant(
                "dead_hook_ignored_while_waiting",
                (('sgPhase == "terminating",\n    hooks.contains(h),\n    hooks\' = hooks.exclude(Set(h)), dead\' = dead.union(Set(h)),',
                  'sgPhase == "terminating",\n    hooks.contains(h),\n    hooks\' = hooks, dead\' = dead.union(Set(h)),'),),
                ("hookDiedWhileWaitingTest",),
                (("hookDiedWhileWaitingTest", ("completeSgHooks", 'finish("systemChild")', 'finish("system")',
                                               'finish("root")', "runCallbacks", "completeWhenTerminated")),),
            ),
            # The system guardian stops its child while it waits for the hooks
            # (#634): the child ends with the hook below it, and the system
            # ends without the hook's answer.
            Mutant(
                "stop_child_while_waiting",
                (("""    sgPhase == "terminating",
    hooks' = hooks, sgPhase' = sgPhase, requested' = requested, log' = log, dead' = dead,""",
                  """    sgPhase == "terminating",
    hooks' = Set(), sgPhase' = sgPhase, requested' = requested, log' = log.append("systemChild"),
    dead' = allHooks,"""),),
                ("stopChildWhileWaitingTest",),
                (("stopChildWhileWaitingTest", ('hookFinish("hookA")', 'finish("systemChild")')),),
            ),
            # whenTerminated completes normally after a failure of the root
            # guardian (#408).
            Mutant(
                "root_failure_succeeds",
                (('outcome\' = if (requested == RootFailure) "failed" else "ok",', 'outcome\' = "ok",'),),
                ("rootFailureTest",),
            ),
            # A failure of the root guardian or of /system stops /user first
            # (#409).
            Mutant(
                "user_first_on_failure",
                (("pure def systemFirst(r: Request): bool = failure(r)", "pure def systemFirst(r: Request): bool = false"),
                 *((f".then(request({request}))\n{SYSTEM_TERMINATION_FAILURE_ORDER}",
                    f".then(request({request}))\n{SYSTEM_TERMINATION_USER_FIRST_ORDER}")
                   for request in ("SystemFailure", "RootFailure"))),
                ("systemFailureTest", "rootFailureTest"),
            ),
            # The termination callbacks run in the order they were registered
            # (#480).
            Mutant(
                "callbacks_in_registration_order",
                ((SYSTEM_TERMINATION_REVERSED, "callbacks"),),
                ("ordinaryTest",),
            ),
            # The termination callbacks run twice (#480).
            Mutant(
                "callbacks_twice",
                ((f"log.concat({SYSTEM_TERMINATION_REVERSED})",
                  f"log.concat({SYSTEM_TERMINATION_REVERSED}).concat({SYSTEM_TERMINATION_REVERSED})"),),
                ("ordinaryTest",),
            ),
            # whenTerminated completes before the termination callbacks run
            # (#480, #741).
            Mutant(
                "completes_before_callbacks",
                (("    callbacksRan, outcome == \"\",", "    logged(log, \"root\"), outcome == \"\","),
                 (".then(runCallbacks).then(completeWhenTerminated)\n    .then(registerCallback(\"cbC\"))",
                  ".then(completeWhenTerminated).then(runCallbacks)\n    .then(registerCallback(\"cbC\"))")),
                ("ordinaryTest",),
            ),
        ),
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
            Mutant(name, ((ACTOR_TERMINATION_INIT,
                           ACTOR_TERMINATION_INIT.replace("initWithRoot(md,", f"initWithRoot({mode},")),), runs)
            for name, mode, runs in (
                ("notify_before_post_stop", "NotifyBeforePostStop",
                 ("aWatchingParentLearnsOfItsChildFirstTest", "aFailingGuardianDeciderStopsTheGuardianTest")),
                ("notify_twice", "NotifyTwice",
                 ("aWatchingParentLearnsOfItsChildFirstTest", "aKilledGuardianStopsEveryActorTest",
                  "aFailingGuardianDeciderStopsTheGuardianTest")),
                ("ignore_undecided_recreate", "IgnoreUndecidedRecreate", ("anEscalatedStartFailureIsRetriedAfterTheParentRestartTest",)),
                ("no_survivor_recreate", "NoSurvivorRecreate",
                 ("aParentsRestartRecreatesTheChildrenItKeepsTest",
                  "anEscalatedStartFailureIsRetriedAfterTheParentRestartTest")),
                ("guardian_keeps_spawning", "GuardianKeepsSpawning", ("noTopLevelActorStartsUnderADownGuardianTest",)),
                ("guardian_ignores_failure", "GuardianIgnoresFailure", ("aFailingGuardianDeciderStopsTheGuardianTest",)),
                ("pre_restart_panic_aborts", "PreRestartPanicAborts", ("aPanickingPreRestartStillRestartsTest",)),
                ("pre_restart_panic_fatal", "PreRestartPanicFatal", ("aPanickingPreRestartDoesNotSkipTheNextPreRestartTest",)),
                ("untold_escalation", "UntoldEscalation", ("untoldEscalationLeavesTheParentSuspendedTest",)),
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
        # runs whose observed state that mode changes.
        mutants=tuple(
            Mutant(name, (("action init = initWith(Fixed)", f"action init = initWith({mode})"),), runs)
            for name, mode, runs in (
                ("clears_fatal", "ClearsFatalOnSuccess", ("fatalSurvivesSuccessAndNextReceiveFailureTest",)),
                ("overwrites_fatal", "OverwritesFatalOnFailure", ("fatalSurvivesSuccessAndNextReceiveFailureTest",)),
                ("skips_final_hook", "SkipsFinalHook",
                 ("theDefaultParentStopsTheInstalledInstanceTest", "retryBudgetExhaustionStopsTheCurrentInstanceTest")),
                ("resumes_fatal_without_restart", "ResumesFatalWithoutRestart",
                 ("inlinePanicResumesFatalChildWithTheChildFailureAsCauseTest",)),
                ("omits_refused_retry", "OmitsRefusedRetry", ("retryBudgetExhaustionStopsTheCurrentInstanceTest",)),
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
        runs=("closedWatchWitnessTest", "parentT4WitnessTest", "parentNotWatchingWitnessTest",
              "crossSystemWatchWitnessTest", "preRestartWitnessTest"),
        fields=("phase", "watching", "childHeld", "delivered", "deadLetters"),
        mutants=(
            Mutant("ignore_dwn_if_not_watching",
                   (("action init = initWith(Ok)", "action init = initWith(IgnoreDWNIfNotWatching)"),), ("parentNotWatchingWitnessTest",)),
            Mutant("foreign_watch", (), ("foreignWatchAnsweredAsClosedTest",)), Mutant("no_unwatch", (), ("preRestartKeepsWatchTest",)),
        ),
    ),
    # The callers of a TestActorRef and its receive timeout (#898). The broken
    # versions are the check of the end that borrows the system (#384) and the
    # read of a started actor that moves the receive timeout (#515).
    "test_actor_ref": Fixture(
        spec="crates/fraktor-actor/specs/test_actor_ref.qnt",
        out="crates/fraktor-actor/tests/fixtures/test_actor_ref/callers_traces.json",
        runs=("endCheckFromEveryCallerTest", "startedReadKeepsTheDeadlineTest"),
        fields=("answer", "timeouts"),
        mutants=(
            Mutant("end_check_borrows",
                   (("action checkFrom(c: str): bool = checkFromWith(c, false)",
                     "action checkFrom(c: str): bool = checkFromWith(c, true)"),
                    ("action snapshotFrom(c: str): bool = snapshotFromWith(c, false)",
                     "action snapshotFrom(c: str): bool = snapshotFromWith(c, true)")),
                   ("endCheckFromEveryCallerTest",)),
            Mutant("started_read_rearms",
                   (("action deliverHead = deliverAt(0)", "action deliverHead = deliverAtWith(0, true)"),),
                   ("startedReadKeepsTheDeadlineTest",)),
        ),
    ),
    "event_sink_replacement": Fixture(
        spec="crates/fraktor-actor/specs/event_sink_replacement.qnt",
        out="crates/fraktor-actor/tests/event_sink_replacement_traces.json",
        runs=("replaceAReenteringSinkTest",),
        fields=("log",),
        # Before #868 the replaced sink was dropped with the slot's lock held.
        mutants=(Mutant("drops_under_the_lock", (("retired' = slot, held' = false,", "retired' = slot, held' = true,"),)),),
    ),
}


def run_span(source: str, run: str) -> tuple[int, int]:
    """The start and end in `source` of the run's chain, after its `=`."""
    match = re.search(rf"\brun\s+{re.escape(run)}\s*=", source)
    if match is None:
        raise SystemExit(f"run {run} not found")
    end = re.search(r"\n\s*(run|val|def|pure|action|var|type|temporal)\b|\n}", source[match.end():])
    return match.end(), match.end() + end.start() if end else len(source)


def run_body(source: str, run: str) -> str:
    start, end = run_span(source, run)
    return source[start:end]


def without_expects(source: str) -> str:
    """`source` without the `.expect(...)` of its runs."""
    kept = []
    while (at := source.find(".expect(")) >= 0:
        kept.append(source[:at])
        source = source[balanced(source, at + len(".expect")):]
    return "".join(kept) + source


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
