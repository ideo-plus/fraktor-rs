#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Select the fast gates affected by changes since the merge-base with main."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from fnmatch import fnmatchcase

# fnmatchcase matches '/' with '*', so directory patterns include subdirectories.
GATE_INPUTS = {
    "python": (
        "ledger/tools/*", "tools/license-headers/*", "tools/pekko-source/*",
        "tools/takt-facets/*", "tools/syn-check/*", ".takt/*", ".github/workflows/*",
        "scripts/check_fast_gates_test.py", "scripts/select_fast_gates.py",
        "scripts/check_pr.sh", "scripts/check_pekko_differences*.py",
        "scripts/check_src_hygiene*.py", "scripts/local_rust_pause_guard*.py",
        "scripts/pub_api_diff*.py", "package.json", "rust-toolchain.toml",
    ),
    "ledger": (
        "ledger/*", "docs/pekko-differences.md", "docs/baseline/v2.0.0-*",
        "tools/pekko-source/*", "scripts/check_pekko_differences.py",
        ".takt/*", ".github/workflows/*", ".gitignore",
    ),
    "license": ("crates/*.rs", "tools/license-headers/*", "docs/design/issue-206-*"),
    "hygiene": ("crates/*", "scripts/check_src_hygiene.py", "scripts/src-hygiene-allow-baseline.json"),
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


def changed_paths() -> set[str]:
    try:
        base = git_output("merge-base", "HEAD", "refs/remotes/origin/main")
    except subprocess.CalledProcessError:
        base = git_output("merge-base", "HEAD", "refs/heads/main")
    diff = ("diff", "--name-only", "-z", "--no-renames")
    ref = base.strip().decode("ascii")
    tracked = git_output(*diff, ref, "--")
    staged = git_output(*diff, "--cached", ref, "--")
    untracked = git_output("ls-files", "-z", "--others", "--exclude-standard")
    return set(os.fsdecode(tracked + staged + untracked).split("\0")) - {""}


def select_gates(run_all: bool) -> list[str]:
    if run_all:
        return list(GATE_INPUTS)
    try:
        paths = changed_paths()
    except (OSError, subprocess.CalledProcessError):
        print("info: Git changes unavailable; running all fast gates", file=sys.stderr)
        return list(GATE_INPUTS)
    if "scripts/check_fast_gates.sh" in paths:
        return list(GATE_INPUTS)
    return [
        gate for gate, patterns in GATE_INPUTS.items()
        if any(fnmatchcase(path, pattern) for path in paths for pattern in patterns)
    ]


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
