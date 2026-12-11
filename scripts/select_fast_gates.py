#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Select the fast gates affected by changes since the merge-base with main."""

from __future__ import annotations

import argparse
import csv
import json
import posixpath
import os
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path

LICENSE_MANIFEST = Path("docs/design/issue-206-file-origin.tsv")
LEDGER_NODES = Path("ledger/nodes.yaml")

# fnmatchcase matches '/' with '*', so directory patterns include subdirectories.
GATE_INPUTS = {
    "public-api": (
        "crates/*", "tools/syn-check/*", "tools/lean/*", "tools/*.rs", "tools/*.qnt",
        "tools/*.json", "tools/*/Cargo.toml", "mbt-replays/*", "quint-verify/*",
        "scripts/check_public_api_verif_coverage*.py", "scripts/public_api_verif_evidence.py",
        "scripts/check_mbt_gate*.py", "scripts/quint_lean_inventory.py", "scripts/lean_verify_ci.py",
        "scripts/lean_proof_source.py",
        "scripts/bug_pr_mbt_routes.py", "scripts/mbt_registry.py",
        "scripts/check_direct_spin_mutex.py", "scripts/direct_spin_mutex_scan.py",
        "scripts/*_traces.py", "scripts/*_fixtures.py", "scripts/quint_fixtures/*",
        "docs/verification/public-api-*.tsv", "docs/verification/public-api-*.json",
        "docs/verification/public-api-*.sha256", "Cargo.toml", "Cargo.lock", "rust-toolchain.toml",
    ),
    "python": (
        "ledger/tools/*", "tools/license-headers/*", "tools/pekko-source/*",
        "tools/takt-facets/*", "tools/syn-check/*", "tools/merge-gate/*", "tools/lean/*", ".takt/*",
        ".github/workflows/*", ".github/actions/*",
        "scripts/check_fast_gates_test.py", "scripts/select_fast_gates.py",
        "scripts/check_pr.sh", "scripts/check_pr_entry_test.py", "scripts/check_pr_formal_gate_test.py",
        "scripts/select_formal_targets.py", "scripts/lean_regenerate_check.py", "scripts/quint_full_frame.py",
        "scripts/lean_verify_ci*.py", "scripts/check_lean_targets*.py", "scripts/lean_proof_source.py",
        "scripts/select_rust_scope*.py",
        "scripts/select_check_pr_jobs*.py", "scripts/select_pr_ci_jobs*.py", "scripts/check_pr_scope_test.py",
        "scripts/check_pekko_differences*.py",
        "scripts/check_src_hygiene*.py", "scripts/check_ignored_tests*.py", "scripts/ignored_tests_scan.py",
        "scripts/check_test_time_factor*.py",
        "scripts/check_typed_actor_context_tests*.py",
        "scripts/check_direct_spin_mutex*.py", "scripts/direct_spin_mutex_scan.py",
        "scripts/check_domain_lean_coverage*.py",
        "scripts/local_rust_pause_guard*.py",
        "scripts/pub_api_diff*.py", "scripts/compare_test_runs*.py",
        "scripts/check_public_api_verif_coverage*.py", "scripts/public_api_verif_evidence.py",
        "scripts/mbt_test_selection*.py", "scripts/bug_pr_mbt*.py", "scripts/bug_pr_shift_left*.py", "mbt-replays.json",
        "scripts/check_thread_fix_commits*.py",
        "scripts/mbt_registry*.py", "scripts/check_mbt_gate*.py", "ledger/mbt-targets.json", "ledger/mbt-targets/*",
        "scripts/mbt-trace-gate-baseline.json", "*mbt*.rs", "*_replay_test.rs",
        "scripts/formal_verification_catches*.py", "ledger/formal-verification-catches/*",
        "ledger/formal-verification-catches.json",
        "scripts/collect_dev_metrics*.py",
        "mbt-replays/*", "quint-verify.json", "quint-verify/*",
        "scripts/gha_expr.py", "scripts/workflow_triggers_test.py", "scripts/check_workflows*.py",
        "scripts/ci_quint_parts.py", "scripts/merge_group_sweep.py", "scripts/quint_net_report.py",
        "scripts/review_bot_wait*.py", "scripts/review_ci_sync*.py",
        "scripts/check_test_files_run*.py", "scripts/check_examples_output*.py",
        "scripts/quint_lean_inventory*.py", "docs/design/quint-lean-coverage.md", "docs/goals/*", "*.qnt",
        "tools/opencode-router/*", "*_test.py", "*.sh",
        "package.json", "rust-toolchain.toml",
    ),
    "ledger": (
        "ledger/*", "docs/*", "scripts/*", "tools/pekko-source/*",
        ".takt/*", ".github/workflows/*", ".gitignore",
    ),
    "license": ("crates/*.rs", "tools/license-headers/*", "docs/design/issue-206-*"),
    "hygiene": (
        "crates/*", "*.rs", "scripts/check_src_hygiene.py", "scripts/check_ignored_tests.py",
        "scripts/ignored_tests_scan.py", "scripts/bug_pr_mbt*.py", "scripts/mbt_registry.py",
        "scripts/check_typed_actor_context_tests.py",
        "scripts/check_direct_spin_mutex.py", "scripts/direct_spin_mutex_scan.py",
        "scripts/check_test_time_factor.py", "scripts/test-time-factor-baseline.json", "tools/syn-check/*",
        "scripts/check_domain_lean_coverage.py", "scripts/lean_verify_ci.py", "tools/lean/*",
        "scripts/lean_proof_source.py", "scripts/check_mbt_gate_scan.py",
        "scripts/src-hygiene-allow-baseline.json",
        "scripts/direct-spin-mutex-baseline.json",
        "scripts/direct-spin-mutex-exclusions.json",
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


# The python gate runs these in order. Most take a second or less and always run.
# The slow ones (#1502: 10 s to 2 min each, 366 s of 397 s in all) run only when a
# path they read changes. Their inputs are the repo files each one was seen to open
# or import under an audit hook, widened to directories. GitHub Actions and --all
# run every test.
PYTHON_TESTS = (
    PythonTest("ledger/tools/goal_complete_gate_test.py", yaml=True, inputs=(
        "ledger/tools/*", ".takt/*", "docs/goals/*", "ledger/nodes.yaml", "tools/pekko-source/*",
        "scripts/local_rust_pause_guard.py",
    )),
    # verify_green.py runs the real tools/syn-check through cargo, which the audit hook does not see.
    PythonTest("ledger/tools/verify_red_test.py", yaml=True, inputs=(
        "ledger/tools/*", ".takt/*", "scripts/local_rust_pause_guard.py", "tools/pekko-source/*",
        "tools/syn-check/*",
    )),
    PythonTest("ledger/tools/verify_green_test.py", yaml=True, inputs=(
        "ledger/tools/*", ".takt/*", "scripts/local_rust_pause_guard.py", "tools/pekko-source/*",
        "tools/syn-check/*",
        "scripts/aislop-*", "package*.json",
    )),
    PythonTest("ledger/tools/verify_green_test_aislop.py", yaml=True),
    PythonTest("ledger/tools/verify_green_test_crate.py", yaml=True),
    PythonTest("ledger/tools/pekko_baseline_test.py", yaml=True, inputs=(
        "ledger/*", ".takt/*", ".github/workflows/*", ".gitignore", "crates/*",
        "docs/pekko-differences.md", "docs/pekko-differences/*", "docs/baseline/*", "tools/pekko-source/*", "scripts/local_rust_pause_guard.py",
    )),
    PythonTest("ledger/tools/ledger_scala_cases_test.py", yaml=True),
    PythonTest("ledger/tools/ledger_ignored_cases_test.py", yaml=True),
    PythonTest("ledger/tools/rollup_counts_test.py", yaml=True),
    PythonTest("ledger/tools/conditional_exclusion_test.py", yaml=True),
    PythonTest("ledger/tools/case_record_rules_test.py", yaml=True),
    PythonTest("ledger/tools/retired_lineage_test.py", yaml=True),
    PythonTest("ledger/tools/reverify_against_test.py", yaml=True),
    PythonTest("ledger/tools/relocate_nodes_test.py", yaml=True),
    PythonTest("ledger/tools/report_ledger_1to1_test.py", yaml=True),
    PythonTest("ledger/tools/spec_port_gaps_test.py", yaml=True),
    PythonTest("ledger/tools/spec_port_gaps_guard_test.py", yaml=False),
    PythonTest("ledger/tools/stream_inventory_test.py", yaml=True),
    PythonTest("tools/license-headers/classify_file_origin_test.py", yaml=True),
    PythonTest("tools/license-headers/check_changed_origins_test.py", yaml=True),
    PythonTest("tools/license-headers/license_headers_test.py", yaml=True),
    PythonTest("tools/pekko-source/prepare_pekko_source_test.py", yaml=True),
    PythonTest("tools/takt-facets/knowledge_budget_test.py", yaml=True),
    PythonTest("tools/merge-gate/review_threads_gate_test.py", yaml=False),
    PythonTest("tools/merge-gate/merge_queue_gate_test.py", yaml=False),
    PythonTest("scripts/check_src_hygiene_test.py", yaml=False),
    PythonTest("scripts/check_ignored_tests_test.py", yaml=False),
    PythonTest("scripts/check_test_time_factor_test.py", yaml=False),
    PythonTest("scripts/check_typed_actor_context_tests_test.py", yaml=False),
    PythonTest("scripts/check_direct_spin_mutex_test.py", yaml=False),
    PythonTest("scripts/check_domain_lean_coverage_test.py", yaml=False),
    PythonTest("scripts/local_rust_pause_guard_test.py", yaml=False),
    PythonTest("scripts/pub_api_diff_test.py", yaml=False),
    PythonTest("scripts/check_public_api_verif_coverage_test.py", yaml=False, inputs=(
        "scripts/check_public_api_verif_coverage.py", "scripts/public_api_verif_evidence.py", "tools/syn-check/*",
        "scripts/check_mbt_gate*.py", "scripts/quint_lean_inventory.py", "scripts/lean_verify_ci.py",
        "scripts/lean_proof_source.py",
        "scripts/bug_pr_mbt_routes.py", "scripts/mbt_registry.py",
        "scripts/check_direct_spin_mutex.py", "scripts/direct_spin_mutex_scan.py",
    )),
    PythonTest("scripts/check_pekko_differences_test.py", yaml=True),
    PythonTest("scripts/check_fast_gates_test.py", yaml=True, inputs=(
        "scripts/check_fast_gates*", "scripts/select_fast_gates.py", "scripts/local_rust_pause_guard.py",
    )),
    PythonTest("scripts/select_fast_gates_audit_test.py", yaml=True, inputs=(
        "scripts/select_fast_gates.py", "scripts/check_fast_gates.sh", "scripts/local_rust_pause_guard.py",
        "ledger/tools/*", "scripts/check_pekko_differences.py", "scripts/check_src_hygiene.py",
        "scripts/check_ignored_tests.py", "scripts/check_typed_actor_context_tests.py",
        "scripts/check_direct_spin_mutex.py", "scripts/direct_spin_mutex_scan.py", "scripts/mbt_registry.py",
        "scripts/quint_lean_inventory.py", "scripts/lean_proof_source.py", "scripts/bug_pr_mbt*.py",
    )),
    PythonTest("scripts/select_fast_gates_closure_test.py", yaml=False),
    PythonTest("scripts/check_pr_entry_test.py", yaml=False),
    PythonTest("scripts/check_pr_formal_gate_test.py", yaml=False),
    PythonTest("scripts/select_rust_scope_test.py", yaml=False),
    PythonTest("scripts/select_check_pr_jobs_test.py", yaml=False),
    PythonTest("scripts/select_pr_ci_jobs_test.py", yaml=True),
    PythonTest("scripts/check_pr_scope_test.py", yaml=False),
    PythonTest("scripts/compare_test_runs_test.py", yaml=False),
    PythonTest("scripts/mbt_test_selection_test.py", yaml=False),
    PythonTest("scripts/bug_pr_mbt_test.py", yaml=False, inputs=(
        "scripts/bug_pr_mbt*.py", "scripts/mbt_registry.py", "scripts/mbt_registry_fixture.py",
        "scripts/mbt_test_selection.py",
    )),
    PythonTest("scripts/bug_pr_shift_left_test.py", yaml=False),
    PythonTest("scripts/mbt_registry_test.py", yaml=False),
    PythonTest("scripts/formal_verification_catches_test.py", yaml=False),
    PythonTest("scripts/collect_dev_metrics_test.py", yaml=False),
    PythonTest("scripts/check_mbt_gate_test.py", yaml=False),
    PythonTest("scripts/check_mbt_gate_traces_test.py", yaml=False),
    PythonTest("scripts/check_thread_fix_commits_test.py", yaml=False),
    PythonTest("scripts/review_bot_wait_test.py", yaml=False),
    PythonTest("scripts/review_ci_sync_test.py", yaml=False),
    PythonTest("scripts/workflow_triggers_test.py", yaml=True),
    PythonTest("scripts/quint_evaluator_action_test.py", yaml=True),
    PythonTest("scripts/quint_check_specs_test.py", yaml=False),
    PythonTest("scripts/check_workflows_test.py", yaml=True),
    PythonTest("scripts/check_workflows.py", yaml=True),
    PythonTest("scripts/check_lean_targets.py", yaml=True),
    PythonTest("scripts/check_lean_targets_test.py", yaml=True),
    PythonTest("scripts/lean_verify_ci_test.py", yaml=True),
    PythonTest("scripts/actor_internal_hook_test.py", yaml=False, inputs=(
        "scripts/actor_internal_hook_test.py", "crates/*", "Cargo.toml", "Cargo.lock",
    )),
    PythonTest("tools/license-headers/license_headers_cli_test.py", yaml=False),
    PythonTest("tools/opencode-router/opencode_router_test.py", yaml=False, inputs=("tools/opencode-router/*",)),
    PythonTest("scripts/check_test_files_run_test.py", yaml=False),
    PythonTest("scripts/check_examples_output_test.py", yaml=False),
    PythonTest("scripts/quint_lean_inventory_test.py", yaml=False),
    PythonTest("tools/lean/scripts/build_test.py", yaml=False),
    PythonTest("scripts/check_test_files_run.py", yaml=False),
)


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


def _dicts(value: object) -> list[dict]:
    return [item for item in value if isinstance(item, dict)] if isinstance(value, list) else []


def _ledger_inputs_from_doc(doc: object) -> tuple[set[str], tuple[str, ...]]:
    """Collect the Rust files check-ledger reads from a loaded ledger/nodes.yaml."""
    nodes = _dicts(doc.get("nodes") if isinstance(doc, dict) else None)
    rusts = [node["rust"] for node in nodes if isinstance(node.get("rust"), dict)]
    outside = [entry.get("file") for rust in rusts for entry in _dicts(rust.get("cases_outside_test_file"))]
    carried = [entry.get("rust_test") for node in nodes if isinstance(node.get("cases"), dict)
               for entry in _dicts(node["cases"].get("carried"))]
    exact = {posixpath.normpath(path) for path in [rust.get("test_file") for rust in rusts] + outside + carried
             if isinstance(path, str) and path}
    globs = {f"{posixpath.normpath(path).split('/src/', 1)[0]}/src/*.rs"
             for path in outside if isinstance(path, str) and "/src/" in path}
    return exact, tuple(sorted(globs))


_PYYAML_CHILD = (
    "import json, sys; from pathlib import Path; sys.path.insert(0, sys.argv[1]); "
    "import select_fast_gates as s; "
    "exact, globs = s.ledger_registered_inputs(Path(sys.argv[2])); "
    "print(json.dumps([sorted(exact), list(globs)]))"
)


def parse_registered_inputs(output: str) -> tuple[set[str], tuple[str, ...]] | None:
    """Parse the `[exact_paths, crate_src_globs]` JSON printed by _PYYAML_CHILD, or None if it is not that."""
    try:
        exact, globs = json.loads(output)
    except (ValueError, TypeError):
        return None
    pair = all(isinstance(paths, list) and all(isinstance(path, str) for path in paths) for paths in (exact, globs))
    return (set(exact), tuple(globs)) if pair else None


def ledger_registered_inputs(ledger_path: Path = LEDGER_NODES) -> tuple[set[str], tuple[str, ...]]:
    """Return (exact_paths, crate_src_globs) of ledger/nodes.yaml, read through `uv run --with pyyaml` without PyYAML."""
    if not ledger_path.is_file():
        return set(), ()
    try:
        import yaml
    except ImportError:
        result = subprocess.run(
            ["uv", "run", "--quiet", "--with", "pyyaml", "python3", "-c", _PYYAML_CHILD,
             str(Path(__file__).resolve().parent), str(ledger_path)],
            capture_output=True, text=True, check=False,
        )
        if (inputs := parse_registered_inputs(result.stdout) if result.returncode == 0 else None) is not None:
            return inputs
        print(f"info: could not read {ledger_path} with PyYAML; any crate Rust change selects ledger\n{result.stderr}", file=sys.stderr)
        return set(), ("crates/*.rs",)
    try:
        doc = yaml.safe_load(ledger_path.read_text(encoding="utf-8"))
    except (yaml.YAMLError, ValueError):
        return set(), ("crates/*.rs",)  # an unreadable ledger: every crate Rust change selects ledger
    return _ledger_inputs_from_doc(doc)


def ledger_path_matcher(ledger_path: Path = LEDGER_NODES) -> Callable[[str], bool]:
    """Return a predicate matching paths read by pekko_baseline.py check-ledger."""
    exact_paths, src_globs = ledger_registered_inputs(ledger_path)
    return lambda path: path in exact_paths or any(fnmatchcase(path, pattern) for pattern in src_globs)


def changed_paths(base: str) -> set[str]:
    untracked = git_output("ls-files", "-z", "--others", "--exclude-standard")
    return tracked_paths(base) | (set(os.fsdecode(untracked).split("\0")) - {""})


def registered_mbt_sources() -> set[str]:
    """MBT sources named by `mbt-replays/*.json`, which the python gate's MBT checks read whatever their name."""
    sources: set[str] = set()
    for registration in Path("mbt-replays").glob("*.json"):
        try:
            source = json.loads(registration.read_text(encoding="utf-8")).get("source")
        except (ValueError, AttributeError):
            continue
        if isinstance(source, str) and source:
            sources.add(posixpath.normpath(source))
    return sources


def gates_for_changes() -> set[str]:
    base = merge_base()
    paths = changed_paths(base)
    if "scripts/check_fast_gates.sh" in paths:
        return set(GATE_INPUTS)
    gates = {
        gate for gate, patterns in GATE_INPUTS.items()
        if any(fnmatchcase(path, pattern) for path in paths for pattern in patterns)
    }
    if "python" not in gates and paths & registered_mbt_sources():
        gates.add("python")
    crate_paths = {path for path in paths if fnmatchcase(path, "crates/*")}
    if crate_paths and "ledger" not in gates and any(map(ledger_path_matcher(), crate_paths)):
        gates.add("ledger")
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
    if run_all:
        return list(PYTHON_TESTS), []
    try:
        paths = changed_paths(merge_base())
    except (OSError, UnicodeError, subprocess.CalledProcessError):
        return list(PYTHON_TESTS), []
    chosen = python_tests_for(paths)
    return chosen, [test for test in PYTHON_TESTS if test not in chosen]


def python_tests_for(paths: set[str]) -> list[PythonTest]:
    """The python tests a change to paths runs, given the python gate runs."""
    if "scripts/check_fast_gates.sh" in paths or unclaimed_python_code(paths):
        return list(PYTHON_TESTS)
    return [test for test in PYTHON_TESTS if test.selected_by(paths)]


def unclaimed_python_code(paths: set[str]) -> list[str]:
    """Python code of the python gate that no slow test declares as an input.

    The inputs were audited, but a slow test may come to read code they miss,
    so such a change runs every test. Data files keep the narrowed selection.
    """
    declared = [test for test in PYTHON_TESTS if test.inputs is not None]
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
            for test in PYTHON_TESTS:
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
