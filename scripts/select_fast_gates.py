#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Select the fast gates affected by changes since the merge-base with main."""

from __future__ import annotations

import argparse
import ast
import csv
import os
import subprocess
import sys
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path

LICENSE_MANIFEST = Path("docs/design/issue-206-file-origin.tsv")

# fnmatchcase matches '/' with '*', so directory patterns include subdirectories.
GATE_INPUTS = {
    "python": (
        "ledger/tools/*", "tools/license-headers/*", "tools/pekko-source/*",
        "tools/takt-facets/*", "tools/syn-check/*", "tools/merge-gate/*", "tools/lean/*", ".takt/*",
        ".github/workflows/*",
        "scripts/check_fast_gates_test.py", "scripts/select_fast_gates.py",
        "scripts/check_pr.sh", "scripts/check_pr_entry_test.py", "scripts/select_rust_scope*.py",
        "scripts/check_pekko_differences*.py",
        "scripts/check_src_hygiene*.py", "scripts/check_ignored_tests*.py", "scripts/local_rust_pause_guard*.py",
        "scripts/pub_api_diff*.py", "scripts/compare_test_runs*.py",
        "scripts/mbt_test_selection*.py", "scripts/bug_pr_mbt*.py", "scripts/bug_pr_shift_left*.py", "mbt-replays.json",
        "scripts/check_thread_fix_commits*.py",
        "scripts/mbt_registry*.py", "ledger/mbt-targets.json", "ledger/mbt-targets/*",
        "mbt-replays/*", "quint-verify.json", "quint-verify/*",
        "scripts/gha_expr.py", "scripts/workflow_triggers_test.py", "scripts/check_workflows*.py",
        "scripts/check_test_files_run*.py", "tools/opencode-router/*", "*_test.py", "*.sh",
        "package.json", "rust-toolchain.toml",
    ),
    "ledger": (
        "ledger/*", "docs/pekko-differences.md", "docs/baseline/v2.0.0-*",
        "tools/pekko-source/*", "scripts/check_pekko_differences.py",
        ".takt/*", ".github/workflows/*", ".gitignore",
    ),
    "license": ("crates/*.rs", "tools/license-headers/*", "docs/design/issue-206-*"),
    "hygiene": (
        "crates/*", "*.rs", "*.py", "*.mjs", "*.js", "*.cjs", "*.ts", "*.sh", "*.qnt",
        "scripts/check_src_hygiene.py", "scripts/check_ignored_tests.py",
        "scripts/check_file_line_limits.py", "scripts/check_quint_invariants.py",
        "scripts/src-hygiene-allow-baseline.json", "scripts/aislop-accepted.json",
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


@dataclass(frozen=True)
class PythonTest:
    """One test of the python gate. A test with inputs runs only when a changed path matches them."""

    path: str
    yaml: bool
    inputs: tuple[str, ...] | None = None

    def selected_by(self, paths: set[str]) -> bool:
        return self.inputs is None or any(
            fnmatchcase(path, pattern) for path in paths for pattern in (self.path, *self.inputs)
        )


# Slow tests (#1502: 10 s to 2 min each) run only when a path they read changes.
# Their inputs are the repo files each one was seen to open or import under an
# audit hook, widened to directories. GitHub Actions and --all run every test.
SLOW_TEST_INPUTS: dict[str, tuple[str, ...]] = {
    "ledger/tools/goal_complete_gate_test.py": (
        "ledger/tools/*", ".takt/*", "docs/goals/*", "ledger/nodes.yaml", "tools/pekko-source/*",
        "scripts/local_rust_pause_guard.py",
    ),
    # verify_green.py runs the real tools/syn-check through cargo, which the audit hook does not see.
    "ledger/tools/verify_red_test.py": (
        "ledger/tools/*", ".takt/*", "scripts/local_rust_pause_guard.py", "tools/pekko-source/*",
        "tools/syn-check/*",
    ),
    "ledger/tools/verify_green_test.py": (
        "ledger/tools/*", ".takt/*", "scripts/local_rust_pause_guard.py", "tools/pekko-source/*",
        "tools/syn-check/*",
        "scripts/aislop-*", "package*.json",
    ),
    "ledger/tools/pekko_baseline_test.py": (
        "ledger/*", ".takt/*", ".github/workflows/*", ".gitignore", "crates/*",
        "docs/pekko-differences.md", "docs/baseline/*", "tools/pekko-source/*", "scripts/local_rust_pause_guard.py",
    ),
    "scripts/check_fast_gates_test.py": (
        "scripts/check_fast_gates*", "scripts/select_fast_gates.py", "scripts/local_rust_pause_guard.py",
    ),
    "scripts/bug_pr_mbt_test.py": (
        "scripts/bug_pr_mbt*.py", "scripts/mbt_registry.py", "scripts/mbt_registry_fixture.py",
        "scripts/mbt_test_selection.py",
    ),
    "scripts/actor_internal_hook_test.py": (
        "scripts/actor_internal_hook_test.py", "crates/*", "Cargo.toml", "Cargo.lock",
    ),
    "tools/opencode-router/opencode_router_test.py": ("tools/opencode-router/*",),
}

# `*_test.py` files run in full by other CI jobs (ci.yml / quint-verify.yml / check_pr.sh),
# checked by scripts/check_test_files_run.py.
OTHER_GATE_TESTS: frozenset[str] = frozenset({
    "scripts/check_crate_dependencies_test.py",
    "scripts/check_execution_host_definers_test.py",
    "scripts/check_kernel_source_tests_manifest_test.py",
    "scripts/quint_changes_test.py",
    "scripts/quint_full_frame_test.py",
    "scripts/quint_time_margin_test.py",
    "scripts/report_qnt_gaps_test.py",
    "tools/embedded-link-check/check_test.py",
    "tools/execution-host-link-check/check_test.py",
})

# Non-`*_test.py` checks run as part of the python gate.
EXTRA_PYTHON_CHECKS: tuple[PythonTest, ...] = (
    PythonTest("ledger/tools/verify_green_test_aislop.py", yaml=True),
    PythonTest("ledger/tools/verify_green_test_crate.py", yaml=True),
    PythonTest("scripts/check_workflows.py", yaml=True),
    PythonTest("scripts/check_test_files_run.py", yaml=False),
)


def imports_yaml(path: Path, root: Path, seen: set[Path] | None = None) -> bool:
    """Return True when `path` or any local module it imports references `yaml`."""
    visited = set() if seen is None else seen
    resolved = path.resolve()
    if resolved in visited or not resolved.is_file():
        return False
    visited.add(resolved)
    try:
        tree = ast.parse(resolved.read_text(encoding="utf-8"))
    except (OSError, SyntaxError, UnicodeDecodeError):
        return False
    local_modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                top = alias.name.split(".")[0]
                if top == "yaml":
                    return True
                local_modules.append(top)
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            top = node.module.split(".")[0]
            if top == "yaml":
                return True
            local_modules.append(top)
    search_dirs = (resolved.parent, root / "scripts", root / "ledger" / "tools", root / "tools" / "license-headers")
    for module in local_modules:
        for directory in search_dirs:
            candidate = directory / f"{module}.py"
            if candidate.is_file() and imports_yaml(candidate, root, visited):
                return True
    return False


def discover_python_tests(root: Path | None = None) -> tuple[PythonTest, ...]:
    """Auto-discover tracked and untracked `*_test.py` files for the python gate (#1829)."""
    repo_root = Path.cwd() if root is None else root
    git_prefix = ("-C", str(repo_root))
    tracked = git_output(*git_prefix, "ls-files", "-z", "--", "*_test.py")
    untracked = git_output(*git_prefix, "ls-files", "-z", "--others", "--exclude-standard", "--", "*_test.py")
    paths = sorted(
        path for path in (set(os.fsdecode(tracked + untracked).split("\0")) - {""})
        if not path.startswith("node_modules/") and path not in OTHER_GATE_TESTS
    )
    discovered = [
        PythonTest(path, yaml=imports_yaml(repo_root / path, repo_root), inputs=SLOW_TEST_INPUTS.get(path))
        for path in paths
    ]
    return (*discovered, *EXTRA_PYTHON_CHECKS)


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


def changed_paths(base: str) -> set[str]:
    untracked = git_output("ls-files", "-z", "--others", "--exclude-standard")
    return tracked_paths(base) | (set(os.fsdecode(untracked).split("\0")) - {""})


def gates_for_changes() -> set[str]:
    base = merge_base()
    paths = changed_paths(base)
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


def select_python_tests(run_all: bool) -> tuple[list[PythonTest], list[PythonTest]]:
    """Return the python tests to run and the ones the change does not reach."""
    tests = list(discover_python_tests())
    if run_all:
        return tests, []
    try:
        paths = changed_paths(merge_base())
    except (OSError, UnicodeError, subprocess.CalledProcessError):
        return tests, []
    if "scripts/check_fast_gates.sh" in paths:
        return tests, []
    if unclaimed_python_code(paths, tests):
        return tests, []
    chosen = [test for test in tests if test.selected_by(paths)]
    return chosen, [test for test in tests if test not in chosen]


def unclaimed_python_code(paths: set[str], tests: list[PythonTest]) -> list[str]:
    """Python code of the python gate that no slow test declares as an input.

    The inputs were audited, but a slow test may come to read code they miss,
    so such a change runs every test. Data files keep the narrowed selection.
    """
    declared = [test for test in tests if test.inputs is not None]
    return [
        path for path in sorted(paths)
        if path.endswith(".py")
        and any(fnmatchcase(path, pattern) for pattern in GATE_INPUTS["python"])
        and not any(test.selected_by({path}) for test in declared)
    ]


def report_python_gate_skipped() -> None:
    """List every python test in FAST_GATES_SKIPPED_REPORT when the python gate is not selected."""
    report = os.environ.get("FAST_GATES_SKIPPED_REPORT")
    if report:
        with open(report, "a", encoding="utf-8") as handle:
            for test in discover_python_tests():
                handle.write(f"python test {test.path}: no input of the python gate changed\n")


def print_python_tests(run_all: bool) -> None:
    """Print `yaml|plain <path>` per test to run; list the skipped ones in FAST_GATES_SKIPPED_REPORT."""
    chosen, skipped = select_python_tests(run_all)
    for test in chosen:
        print(f"{'yaml' if test.yaml else 'plain'} {test.path}")
    report = os.environ.get("FAST_GATES_SKIPPED_REPORT")
    if report and skipped:
        with open(report, "a", encoding="utf-8") as handle:
            for test in skipped:
                handle.write(f"python test {test.path}: none of its inputs changed\n")


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="bash scripts/check_fast_gates.sh", add_help=False, allow_abbrev=False,
    )
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--skip-aislop", action="store_true")
    parser.add_argument("--python-tests", action="store_true")
    parser.add_argument("--report-python-gate-skipped", action="store_true")
    args = parser.parse_args()
    run_all = args.all or os.environ.get("GITHUB_ACTIONS") == "true"
    if args.report_python_gate_skipped:
        report_python_gate_skipped()
        return
    if args.python_tests:
        print_python_tests(run_all)
        return
    gates = select_gates(run_all)
    print(" ".join(gate for gate in gates if gate != "aislop" or not args.skip_aislop))


if __name__ == "__main__":
    main()
