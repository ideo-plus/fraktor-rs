# SPDX-License-Identifier: Apache-2.0
"""Regenerate the bounded DeathWatch replay fixture with the pinned Quint CLI.

Run `python3 scripts/bounded_death_watch_traces.py --check` to compare it.
"""

import argparse
import json
from pathlib import Path
import subprocess
import tempfile


ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "crates/fraktor-actor/specs/bounded_death_watch.qnt"
FIXTURE = ROOT / "crates/fraktor-actor/tests/bounded_death_watch_traces.json"
RUNS = ("retainsOldValueTest", "unwatchClearsOldValueTest", "callingThreadDeliversTest")


def checkpoint(state):
    return {
        "input": state["input"],
        "queuedNotices": int(state["queuedNotices"]["#bigint"]),
        "refused": int(state["refused"]["#bigint"]),
        "received": state["received"],
    }


def generate():
    with tempfile.TemporaryDirectory() as directory:
        traces = Path(directory)
        subprocess.run(
            [
                str(ROOT / "node_modules/.bin/quint"), "test", "--backend=typescript", "--seed=0x497",
                f"--out-itf={traces / '{test}.itf.json'}", str(SPEC),
            ],
            cwd=ROOT, check=True, stdout=subprocess.DEVNULL,
        )
        result = {}
        for run in RUNS:
            states = json.loads((traces / f"{run}.itf.json").read_text(encoding="utf-8"))["states"]
            result[run] = [checkpoint(frame["state"]) for frame in states]
    return json.dumps(result, indent=2) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    contents = generate()
    if args.check:
        if FIXTURE.read_text(encoding="utf-8") != contents:
            parser.exit(1, f"{FIXTURE.relative_to(ROOT)} is out of date\n")
    else:
        FIXTURE.write_text(contents, encoding="utf-8")


if __name__ == "__main__":
    main()
