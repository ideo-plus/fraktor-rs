"""Regenerates crates/fraktor-actor/tests/terminate_from_receive_traces.json (#708).

Spec: crates/fraktor-actor/specs/terminate_from_receive.qnt, runs
terminateFromReceiveTest, with seed 0x708 and the quint pinned in
package-lock.json. The fixture maps the run to the `log` of each of its
states, which its replay in
crates/fraktor-actor/tests/terminate_from_receive_replay_test.rs reads.

    python3 scripts/terminate_from_receive_traces.py          # rewrite the fixture
    python3 scripts/terminate_from_receive_traces.py --check  # fail if it differs
"""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent.parent
SPEC = "crates/fraktor-actor/specs/terminate_from_receive.qnt"
FIXTURE = ROOT / "crates/fraktor-actor/tests/terminate_from_receive_traces.json"
SEED = "0x708"
RUNS = ("terminateFromReceiveTest",)


def generate() -> str:
    with tempfile.TemporaryDirectory() as out:
        subprocess.run(
            [str(ROOT / "node_modules/.bin/quint"), "test", f"--seed={SEED}", f"--out-itf={out}/{{test}}.itf.json", SPEC],
            cwd=ROOT, check=True, stdout=subprocess.DEVNULL,
        )
        traces = {}
        for run in RUNS:
            states = json.loads(Path(out, f"{run}.itf.json").read_text())["states"]
            traces[run] = [{"log": state["log"]} for state in states]
    lines = [f"{json.dumps(run)}:{json.dumps(states, separators=(',', ':'))}" for run, states in traces.items()]
    return "{\n" + ",\n".join(lines) + "\n}\n"


def main() -> int:
    fixture = generate()
    if sys.argv[1:] == ["--check"]:
        if FIXTURE.read_text() != fixture:
            print(f"{FIXTURE.relative_to(ROOT)} differs from {SPEC}; rerun scripts/terminate_from_receive_traces.py", file=sys.stderr)
            return 1
        return 0
    if sys.argv[1:]:
        print("usage: python3 scripts/terminate_from_receive_traces.py [--check]", file=sys.stderr)
        return 2
    FIXTURE.write_text(fixture)
    return 0


if __name__ == "__main__":
    sys.exit(main())
