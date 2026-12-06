#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check that every tracked Python test file is run in full by a gate.

A `*_test.py` that no gate runs rots unseen: `report_qnt_gaps_test.py` was
run by ci.yml only as `report_qnt_gaps_test.py EvidencePolicyTests`, so its
`ReportTests` broke with the kernel crate split (#1122) and stayed red on
main (#1383, #1500). A test file counts as run when `scripts/check_fast_gates.sh`,
a tracked shell script or a workflow invokes it with `python3` and no unittest
selector after the path. The error names the file and where to add it.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUNNERS = ("*.sh", ".github/workflows/*.yml", ".github/workflows/*.yaml")
TEST_FILES = "*_test.py"
FIX = "scripts/check_fast_gates.sh の python の段に `uv run --with pyyaml python3 {path}` を足す（OS ごとの job で流すなら、その job の run に引数なしで足す）"


def tracked(root: Path, *patterns: str) -> list[str]:
    listed = subprocess.run(["git", "-C", str(root), "ls-files", "-z", "--", *patterns],
                            check=True, capture_output=True, text=True).stdout
    return sorted(path for path in listed.split("\0") if path and not path.startswith("node_modules/"))


def invocations(text: str, path: str) -> list[str]:
    """The arguments that follow each `python3 [options] <path>` in `text`."""
    pattern = re.compile(r"python3?(?:\s+-\S+)*\s+(?:\./)?" + re.escape(path) + r"(?![\w./-])([^\n|&;>)]*)")
    return [match[1].strip() for match in pattern.finditer(text)]


def unrun(root: Path) -> dict[str, str]:
    """Map each test file no runner runs in full to the reason."""
    texts = [(root / runner).read_text(encoding="utf-8") for runner in tracked(root, *RUNNERS)]
    problems = {}
    for path in tracked(root, TEST_FILES):
        found = [arguments for text in texts for arguments in invocations(text, path)]
        if not found:
            problems[path] = "どの検査からも流れていない"
        elif all(arguments and not arguments.startswith("-") for arguments in found):
            problems[path] = f"一部だけ流れている（{'、'.join(sorted(set(found)))}）"
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args(argv)
    problems = unrun(args.root)
    for path, reason in problems.items():
        print(f"{path}: {reason}。{FIX.format(path=path)}", file=sys.stderr)
    print(f"test files run: {len(problems)} not run in full")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
