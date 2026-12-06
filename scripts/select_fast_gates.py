#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Select the fast gates affected by changes since the merge-base with main."""

from __future__ import annotations

import argparse
import csv
import os
import subprocess
import sys
from fnmatch import fnmatchcase
from pathlib import Path

LICENSE_MANIFEST = Path("docs/design/issue-206-file-origin.tsv")

# fnmatchcase matches '/' with '*', so directory patterns include subdirectories.
GATE_INPUTS = {
    "python": (
        "ledger/tools/*", "tools/license-headers/*", "tools/pekko-source/*",
        "tools/takt-facets/*", "tools/syn-check/*", "tools/merge-gate/*", ".takt/*",
        ".github/workflows/*",
        "scripts/check_fast_gates_test.py", "scripts/select_fast_gates.py",
        "scripts/check_pr.sh", "scripts/check_pr_queue*.py", "scripts/select_rust_scope*.py",
        "scripts/check_pekko_differences*.py",
        "scripts/check_src_hygiene*.py", "scripts/check_ignored_tests*.py", "scripts/local_rust_pause_guard*.py",
        "scripts/pub_api_diff*.py", "scripts/compare_test_runs*.py",
        "scripts/mbt_test_selection*.py", "scripts/bug_pr_mbt*.py", "scripts/bug_pr_shift_left*.py", "mbt-replays.json",
        "scripts/check_thread_fix_commits*.py",
        "scripts/mbt_registry*.py", "ledger/mbt-targets.json", "ledger/mbt-targets/*",
        "mbt-replays/*", "quint-verify.json", "quint-verify/*",
        "scripts/gha_expr.py", "scripts/workflow_triggers_test.py", "scripts/check_workflows*.py",
        "package.json", "rust-toolchain.toml",
    ),
    "ledger": (
        "ledger/*", "docs/pekko-differences.md", "docs/baseline/v2.0.0-*",
        "tools/pekko-source/*", "scripts/check_pekko_differences.py",
        ".takt/*", ".github/workflows/*", ".gitignore",
    ),
    "license": ("crates/*.rs", "tools/license-headers/*", "docs/design/issue-206-*"),
    "hygiene": (
        "crates/*", "tools/*.rs", "scripts/check_src_hygiene.py", "scripts/check_ignored_tests.py",
        "scripts/src-hygiene-allow-baseline.json",
    ),
    "aislop": (
        "*.ts", "*.tsx", "*.js", "*.jsx", "*.mjs", "*.cjs", "*.py", "*.go", "*.rs",
        "*.rb", "*.java", "*.scala", "*.sc", "*.php", "*.cs",
        "*.c", "*.cc", "*.cpp", "*.cxx", "*.h", "*.hh", "*.hpp", "*.hxx",
        "package*.json", "patches/*", "*tsconfig*.json", "*jsconfig*.json",
        "*Cargo.toml", "*Cargo.lock", ".cargo/*", "rust-toolchain.toml", "*clippy.toml",
        ".gitignore", ".aislop/*", "scripts/aislop-*.json",
    ),
}


def git_output(*args: str) -> bytes:
    return subprocess.run(["git", *args], check=True, capture_output=True).stdout


def merge_base() -> str:
    try:
        base = git_output("merge-base", "HEAD", "refs/remotes/origin/main")
    except subprocess.CalledProcessError:
        base = git_output("merge-base", "HEAD", "refs/heads/main")
    return base.strip().decode("ascii")


def tracked_paths(base: str, *filters: str) -> set[str]:
    diff = ("diff", "--name-only", "-z", "--no-renames", *filters)
    working = git_output(*diff, base, "--")
    staged = git_output(*diff, "--cached", base, "--")
    return set(os.fsdecode(working + staged).split("\0")) - {""}


def license_inputs_changed(paths: set[str], base: str) -> bool:
    with LICENSE_MANIFEST.open(encoding="utf-8", newline="") as manifest:
        rows = csv.DictReader(manifest, delimiter="\t", quoting=csv.QUOTE_NONE)
        if any(row.get("path") in paths for row in rows):
            return True
    return bool(tracked_paths(base, "-G", "SPDX-License-Identifier:"))


def gates_for_changes() -> set[str]:
    base = merge_base()
    untracked = git_output("ls-files", "-z", "--others", "--exclude-standard")
    paths = tracked_paths(base) | (set(os.fsdecode(untracked).split("\0")) - {""})
    if "scripts/check_fast_gates.sh" in paths:
        return set(GATE_INPUTS)
    gates = {
        gate for gate, patterns in GATE_INPUTS.items()
        if any(fnmatchcase(path, pattern) for path in paths for pattern in patterns)
    }
    if paths and "license" not in gates and license_inputs_changed(paths, base):
        gates.add("license")
    return gates


def select_gates(run_all: bool) -> list[str]:
    if run_all:
        return list(GATE_INPUTS)
    try:
        gates = gates_for_changes()
    except (OSError, UnicodeError, subprocess.CalledProcessError):
        print("info: could not read fast gate inputs; running all fast gates", file=sys.stderr)
        return list(GATE_INPUTS)
    return [gate for gate in GATE_INPUTS if gate in gates]


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="bash scripts/check_fast_gates.sh", add_help=False, allow_abbrev=False,
    )
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--skip-aislop", action="store_true")
    args = parser.parse_args()
    gates = select_gates(args.all or os.environ.get("GITHUB_ACTIONS") == "true")
    print(" ".join(gate for gate in gates if gate != "aislop" or not args.skip_aislop))


if __name__ == "__main__":
    main()
