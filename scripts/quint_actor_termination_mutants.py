#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks that crates/fraktor-actor/specs/actor_termination.qnt rejects its broken copies.

The broken copies are the ones of scripts/quint_actor_termination_evidence.py
that must break an invariant. Each is applied to a copy in a temporary
directory, and `quint run` of that invariant with a fixed seed must report a
violation. Apalache does not check this spec (#1743,
docs/design/issue-1743-actor-termination-apalache.md), so these runs, the runs
of quint test and the Rust replays are its checks.

Run from the repository root after `npm ci`:

    python3 scripts/quint_actor_termination_mutants.py
"""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from pathlib import Path

from quint_actor_termination_evidence import MODEL, MUTANTS, edited

QUINT = "./node_modules/.bin/quint"
SEED = "0x739"


def violates(spec: Path, invariant: str, steps: int, samples: int) -> bool:
    env = {key: value for key, value in os.environ.items() if key != "FORCE_COLOR"}
    env["NO_COLOR"] = "1"
    result = subprocess.run(
        [QUINT, "run", str(spec), "--main=actor_termination_model", f"--invariant={invariant}",
         f"--max-steps={steps}", f"--max-samples={samples}", f"--seed={SEED}"],
        capture_output=True,
        text=True,
        env=env,
    )
    output = result.stdout + result.stderr
    if "[violation]" in output:
        return True
    if result.returncode == 0 and "[ok]" in output:
        return False
    sys.exit(f"quint run on {spec} gave no result:\n{output}")


def main() -> int:
    source = MODEL.read_text(encoding="utf-8")
    failed = []
    with tempfile.TemporaryDirectory() as work:
        copy = Path(work) / MODEL.name
        for invariant, breaks, edits, steps, samples, must_break in MUTANTS:
            if not must_break:
                continue
            copy.write_text(edited(source, edits), encoding="utf-8")
            killed = violates(copy, invariant, steps, samples)
            print(f"{invariant} ({breaks}): {'violation found' if killed else 'NOT KILLED'}", flush=True)
            if not killed:
                failed.append(f"the copy where {breaks} does not break {invariant}")
    for failure in failed:
        print(f"::error::{failure}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
