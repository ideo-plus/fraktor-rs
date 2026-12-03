"""Regenerates the guardian delivery and supervision fixtures (#681, #488).

Each fixture maps named runs in crates/fraktor-actor/specs to their states,
keeping the fields that the replay in crates/fraktor-actor/tests reads.
Generation uses seed 0x417 and the Quint version pinned in package-lock.json.

    python3 scripts/guardian_delivery_traces.py          # rewrite the fixture
    python3 scripts/guardian_delivery_traces.py --check  # fail if it differs
"""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent.parent
SEED = "0x417"
SHUTDOWN = ("input", "systemTerminated", "errors", "rootKillLetters")
SUPERVISION = ("input", "decided", "preRestart", "userStopping")
RUNS_BY_SPEC = {
    "guardian_delivery": {
        "directUserTest": ("input", "childStopped", "hookSenders"),
        "overlappingStopTest": SHUTDOWN,
        "downRootTest": SHUTDOWN,
    },
    "user_guardian_supervision": {
        "deferredDecisionTest": SUPERVISION,
        "queuedKillTest": SUPERVISION,
    },
}


def generate(spec: str, runs: dict[str, tuple[str, ...]]) -> str:
    with tempfile.TemporaryDirectory() as out:
        subprocess.run(
            [str(ROOT / "node_modules/.bin/quint"), "test", f"--seed={SEED}", f"--out-itf={out}/{{test}}.itf.json", spec],
            cwd=ROOT, check=True, stdout=subprocess.DEVNULL,
        )
        traces = {}
        for run, fields in runs.items():
            states = json.loads(Path(out, f"{run}.itf.json").read_text())["states"]
            traces[run] = [{field: state["state"][field] for field in fields} for state in states]
    lines = [f"{json.dumps(run)}:{json.dumps(states, separators=(',', ':'))}" for run, states in traces.items()]
    return "{\n" + ",\n".join(lines) + "\n}\n"


def main() -> int:
    args = sys.argv[1:]
    if args not in ([], ["--check"]):
        print("usage: python3 scripts/guardian_delivery_traces.py [--check]", file=sys.stderr)
        return 2
    for name, runs in RUNS_BY_SPEC.items():
        spec = f"crates/fraktor-actor/specs/{name}.qnt"
        fixture = ROOT / f"crates/fraktor-actor/tests/{name}_traces.json"
        generated = generate(spec, runs)
        if args:
            if fixture.read_text() != generated:
                print(f"{fixture.relative_to(ROOT)} differs from {spec}; regenerate the fixtures", file=sys.stderr)
                return 1
        else:
            fixture.write_text(generated)
    return 0


if __name__ == "__main__":
    sys.exit(main())
