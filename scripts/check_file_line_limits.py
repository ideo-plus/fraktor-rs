#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check non-test source files against aislop's file-too-large line limits without running cargo (#1847).

Matches aislop's `complexity/file-too-large` thresholds (Rust: 1100 lines,
Python/JS/TS/Shell: 440 lines), skipping test files and files accepted for
`complexity/file-too-large` in `scripts/aislop-accepted.json`.

Usage:
    python3 scripts/check_file_line_limits.py [--root DIR] [PATH ...]
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ACCEPTED_REL = Path("scripts/aislop-accepted.json")
RUST_LIMIT = 1100
SOFT_LIMIT = 440
SOFT_EXTENSIONS = (".py", ".mjs", ".js", ".cjs", ".ts", ".sh")
TEST_NAME_RE = re.compile(r"(_test|_tests|\.test|\.spec)\.[A-Za-z0-9]+$")
SKIP_PREFIXES = ("node_modules/", "pekko/", "target/")


@dataclass(frozen=True)
class Violation:
    path: str
    lines: int
    limit: int

    def message(self) -> str:
        return (
            f"error: {self.path}: {self.lines} 行あり、上限 {self.limit} 行を超えている"
            "（aislop complexity/file-too-large で落ちる。#1847）。責務ごとにファイルを分割すること"
        )


def is_test_file(path: str) -> bool:
    """Return True when `path` is a test file exempt from file-too-large."""
    name = path.rsplit("/", 1)[-1]
    if name == "tests.rs" or name.startswith("test_") or TEST_NAME_RE.search(name):
        return True
    parts = path.split("/")[:-1]
    return "tests" in parts


def limit_for(path: str) -> int | None:
    """Return the line limit for `path`, or None if unchecked."""
    if path.startswith(SKIP_PREFIXES) or is_test_file(path):
        return None
    if path.endswith(".rs"):
        return RUST_LIMIT
    if path.endswith(SOFT_EXTENSIONS):
        return SOFT_LIMIT
    return None


def accepted_too_large(root: Path) -> set[str]:
    """Return paths accepted for `complexity/file-too-large` in `scripts/aislop-accepted.json`."""
    accepted_path = root / ACCEPTED_REL
    if not accepted_path.is_file():
        return set()
    data = json.loads(accepted_path.read_text(encoding="utf-8"))
    found: set[str] = set()

    def walk(node: object) -> None:
        if isinstance(node, dict):
            if node.get("rule") == "complexity/file-too-large" and node.get("file"):
                found.add(str(node["file"]))
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(data)
    return found


def repo_files(root: Path) -> list[str]:
    """Return tracked and non-ignored untracked paths in `root`."""
    git_dir = root / ".git"
    if git_dir.exists():
        tracked = subprocess.run(
            ["git", "-C", str(root), "ls-files", "-z"],
            check=True, capture_output=True,
        ).stdout
        untracked = subprocess.run(
            ["git", "-C", str(root), "ls-files", "-z", "--others", "--exclude-standard"],
            check=True, capture_output=True,
        ).stdout
        return sorted(set(os.fsdecode(tracked + untracked).split("\0")) - {""})
    return sorted(
        path.relative_to(root).as_posix()
        for path in root.rglob("*")
        if path.is_file()
    )


def count_lines(path: Path) -> int:
    with path.open("rb") as handle:
        return sum(1 for _ in handle)


def check_paths(root: Path, paths: list[str] | None = None) -> tuple[list[Violation], int]:
    """Check `paths` (or all repo files in `root`) and return `(violations, checked_count)`."""
    candidates = repo_files(root) if not paths else paths
    accepted = accepted_too_large(root)
    violations: list[Violation] = []
    checked = 0
    for rel in candidates:
        if rel in accepted:
            continue
        limit = limit_for(rel)
        if limit is None:
            continue
        full = root / rel
        if not full.is_file():
            continue
        checked += 1
        lines = count_lines(full)
        if lines > limit:
            violations.append(Violation(rel, lines, limit))
    return violations, checked


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("paths", nargs="*")
    args = parser.parse_args(argv)
    violations, checked = check_paths(args.root, args.paths or None)
    for violation in violations:
        print(violation.message(), file=sys.stderr)
    if violations:
        print(f"file line limits: {len(violations)} file(s) over limit (checked {checked})", file=sys.stderr)
        return 1
    print(f"file line limits: OK (checked {checked} files)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
