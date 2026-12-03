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
the replay can show that the real implementation rejects them. A mutant's
runs may fail their own `expect`; their states are written all the same.

    python3 scripts/quint_run_fixtures.py                 # rewrite every fixture
    python3 scripts/quint_run_fixtures.py --check         # fail if one differs
    python3 scripts/quint_run_fixtures.py system_termination   # only this one

The quint is the one pinned in package-lock.json (node_modules/.bin/quint).
"""

from __future__ import annotations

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

    def outputs(self) -> list[tuple[Path, str, tuple[str, ...], str | None]]:
        """Each fixture file with its spec source, its runs, and, for a mutant, its name."""
        source = (ROOT / self.spec).read_text()
        files = [(ROOT / self.out, source, self.runs, None)]
        for name, before, after, runs in self.mutants:
            if source.count(before) != 1:
                raise SystemExit(f"mutant {name} of {self.spec} must match exactly once")
            out = ROOT / self.out.replace("_traces.json", f"_{name}_traces.json")
            files.append((out, source.replace(before, after, 1), runs or self.runs, name))
        return files


FIXTURES = {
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
    "test_fsm_ref_decision": Fixture(
        spec="crates/fraktor-actor/specs/test_fsm_ref_decision.qnt",
        out="crates/fraktor-actor/tests/fixtures/test_fsm_ref_decision/queued_restart_traces.json",
        runs=("queuedRestartLetsDirectCallsFinishTest",),
        fields=("decisions", "machine", "observed", "lastCall"),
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
             str(spec)],
            cwd=ROOT, check=mutant is None, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL if mutant else None,
        )
        traces = {}
        for run in runs:
            states = json.loads(Path(out, f"{run}.itf.json").read_text())["states"]
            steps = actions(source, run)
            if len(steps) != len(states):
                raise SystemExit(f"{run}: {len(steps)} actions but {len(states)} states")
            traces[run] = [
                {"action": step, **{field: state[field] for field in fixture.fields}}
                for step, state in zip(steps, states)
            ]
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
