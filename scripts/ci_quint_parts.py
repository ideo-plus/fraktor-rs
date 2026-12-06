#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Chooses the parts of ci.yml's quint job (#1457).

A PR to main runs the spec and fixture parts only when it changes what they
read: a Quint spec, a fixture, an MBT or Quint Verify registration, a script
of the Quint steps, or the pinned and patched quint. These parts read no Rust source, so
another PR can fail them only through a seed or through its combination with
other PRs, and the merge group run catches both. Every other event (merge
group, push, workflow_dispatch, a PR to another branch) runs every part, and
Fraktor CI Gate fails a merge group run that did not choose the spec parts.
Design: docs/design/merge-queue-heavy-jobs.md.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys

PARTS = (("specs", 20), ("mbt", 15), ("fixtures", 10))
SPEC_PARTS = {"specs", "fixtures"}
SPEC_INPUTS = re.compile(
    r"\.qnt$"
    r"|^crates/[^/]+/specs/"
    r"|^crates/[^/]+/tests/.*\.json$"
    r"|^tools/no-std-reentry-verify/tests/.*\.json$"
    r"|^scripts/(quint|mbt_|fsm_timing_)"
    r"|^scripts/[^/]+_(traces|fixtures|sections)\.py$"
    r"|^(mbt-replays|quint-verify|ledger/mbt-targets)(\.json$|/)"
    r"|^package(-lock)?\.json$"
    r"|^patches/@informalsystems\+quint\+"
)


def touches_spec_inputs(paths: list[str]) -> bool:
    return any(SPEC_INPUTS.search(path) for path in paths)


def selective(event: str, base_ref: str) -> bool:
    """Only a PR to main may leave out the spec parts; the merge queue runs them."""
    return event == "pull_request" and base_ref == "main"


def choose(event: str, base_ref: str, paths: list[str]) -> list[dict]:
    run_specs = not selective(event, base_ref) or touches_spec_inputs(paths)
    return [{"part": part, "timeout": timeout} for part, timeout in PARTS if run_specs or part not in SPEC_PARTS]


def changed_paths() -> list[str]:
    """The files a PR's test merge commit changes against its first parent, the base."""
    out = subprocess.run(
        ["git", "-c", "core.quotepath=false", "diff", "--name-only", "--no-renames", "HEAD^1", "HEAD"],
        check=True, capture_output=True, text=True,
    ).stdout
    return [line for line in out.splitlines() if line]


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--event", required=True)
    parser.add_argument("--base-ref", default="")
    args = parser.parse_args(argv)
    paths = changed_paths() if selective(args.event, args.base_ref) else []
    matrix = choose(args.event, args.base_ref, paths)
    specs = "true" if any(entry["part"] in SPEC_PARTS for entry in matrix) else "false"
    lines = [f"matrix={json.dumps(matrix, separators=(',', ':'))}", f"specs={specs}"]
    print("\n".join(lines))
    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a", encoding="utf-8") as handle:
            handle.write("\n".join(lines) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
