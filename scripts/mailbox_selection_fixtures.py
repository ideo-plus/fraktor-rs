#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate the fixed Quint traces replayed by actor_mailbox_spec.rs."""

import argparse
import json
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "crates/fraktor-actor/specs/mailbox_selection.qnt"
FIXTURE = ROOT / "crates/fraktor-actor/tests/fixtures/mailbox_selection.json"


def trace(step: str, output: Path, *, succeeds: bool) -> list[dict]:
    result = subprocess.run(
        [
            str(ROOT / "node_modules/.bin/quint"), "run", str(SPEC), "--backend=typescript",
            "--seed=0x696", "--max-steps=20", "--invariant=invariant", "--observation=complete",
            f"--step={step}", f"--out-itf={output}",
        ],
        capture_output=True, text=True,
    )
    log = result.stdout + result.stderr
    code, message = (0, "Observed complete") if succeeds else (1, "Invariant violated")
    if result.returncode != code or message not in log:
        raise SystemExit(f"{step}: expected exit {code} and {message!r}\n{log}")
    states = json.loads(output.read_text(encoding="utf-8"))["states"][1:]
    if not states:
        raise SystemExit(f"{step} did not create an actor")
    return [{"input": state["input"], "observed": state["observed"]} for state in states]


def render() -> str:
    with tempfile.TemporaryDirectory(prefix="mailbox-selection-") as directory:
        output = Path(directory, "trace.json")
        fixed = trace("step", output, succeeds=True)
        without_fallback = trace("withoutFallback", output, succeeds=False)[-1]
        without_dispatcher_check = trace("withoutDispatcherCheck", output, succeeds=False)[-1]
        without_balancing_control = trace("withoutBalancingControl", output, succeeds=False)[-1]
    rows = [json.dumps(state, sort_keys=True) for state in fixed]
    return "\n".join([
        "{", '  "fixed": [', "    " + ",\n    ".join(rows), "  ],",
        '  "withoutFallback": ' + json.dumps(without_fallback, sort_keys=True) + ",",
        '  "withoutDispatcherCheck": ' + json.dumps(without_dispatcher_check, sort_keys=True) + ",",
        '  "withoutBalancingControl": ' + json.dumps(without_balancing_control, sort_keys=True),
        "}", "",
    ])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="compare the fixture with fresh Quint runs")
    args = parser.parse_args()
    text = render()
    if args.check:
        if not FIXTURE.is_file() or FIXTURE.read_text(encoding="utf-8") != text:
            raise SystemExit(f"stale fixture: {FIXTURE.relative_to(ROOT)}")
    else:
        FIXTURE.write_text(text, encoding="utf-8")


if __name__ == "__main__":
    main()
