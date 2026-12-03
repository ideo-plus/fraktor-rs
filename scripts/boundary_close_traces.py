"""Regenerates crates/fraktor-actor/tests/boundary_close_traces.json (#635).

Spec: crates/fraktor-actor/specs/boundary_close.qnt, runs every `run` whose
name ends in Test, with seed 0x635 and the quint pinned in package-lock.json.
The fixture maps each run to its states, keeping only the fields its replay in
crates/fraktor-actor/tests/boundary_close_replay_test.rs reads. Every field is
a string, a boolean or a list of strings, so the fixture is plain JSON.

    python3 scripts/boundary_close_traces.py          # rewrite the fixture
    python3 scripts/boundary_close_traces.py --check  # fail if it differs
"""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent.parent
SPEC = "crates/fraktor-actor/specs/boundary_close.qnt"
FIXTURE = ROOT / "crates/fraktor-actor/tests/boundary_close_traces.json"
SEED = "0x635"
FIELDS = (
    "input", "catches", "closeFails", "closeAttempts", "callerUnwound", "completed",
    "callbackRuns", "errors", "held", "released",
)
RUNS = (
    "closeReturnsTest", "caughtFailureTest", "uncaughtFailureTest",
    "droppedUncaughtFailureTest", "droppedCaughtFailureTest",
)


def generate() -> str:
    with tempfile.TemporaryDirectory() as out:
        subprocess.run(
            [str(ROOT / "node_modules/.bin/quint"), "test", f"--seed={SEED}", f"--out-itf={out}/{{test}}.itf.json", SPEC],
            cwd=ROOT, check=True, stdout=subprocess.DEVNULL,
        )
        traces = {}
        for run in RUNS:
            states = json.loads(Path(out, f"{run}.itf.json").read_text())["states"]
            traces[run] = [{field: state[field] for field in FIELDS} for state in states]
    lines = [f"{json.dumps(run)}:{json.dumps(states, separators=(',', ':'))}" for run, states in traces.items()]
    return "{\n" + ",\n".join(lines) + "\n}\n"


def main() -> int:
    fixture = generate()
    if sys.argv[1:] == ["--check"]:
        if FIXTURE.read_text() != fixture:
            print(f"{FIXTURE.relative_to(ROOT)} differs from {SPEC}; rerun scripts/boundary_close_traces.py", file=sys.stderr)
            return 1
        return 0
    if sys.argv[1:]:
        print("usage: python3 scripts/boundary_close_traces.py [--check]", file=sys.stderr)
        return 2
    FIXTURE.write_text(fixture)
    return 0


if __name__ == "__main__":
    sys.exit(main())
