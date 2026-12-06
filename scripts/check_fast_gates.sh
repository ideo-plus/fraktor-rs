#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Runs the fast gates affected by committed, staged, unstaged, or untracked
# changes since the merge-base with origin/main (local main if necessary).
# Runs all gates on GitHub Actions, with --all, or if Git changes are unavailable.
#
# While the local Rust build is paused, scripts/local_rust_pause_guard.py stops
# here before any gate, with or without --skip-aislop: some Python tests start
# cargo, and aislop runs cargo clippy (#817). It prints cargo-free commands to run
# instead.
#
# Usage:
#   bash scripts/check_fast_gates.sh
#   bash scripts/check_fast_gates.sh --all
#   bash scripts/check_fast_gates.sh [--all] --skip-aislop
set -euo pipefail
unset CDPATH

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$repo_root"

gates="$(python3 scripts/select_fast_gates.py "$@")"
python3 scripts/local_rust_pause_guard.py

if [ -z "$gates" ]; then
  echo "fast gates: no affected gates"
  exit 0
fi

selected() {
  [[ " $gates " == *" $1 "* ]]
}

if [ "$gates" != aislop ] && ! command -v uv >/dev/null 2>&1; then
  echo "error: 'uv' is required to run Python gates. Install uv (https://docs.astral.sh/uv/) and rerun: bash scripts/check_fast_gates.sh" >&2
  exit 2
fi

if selected aislop; then
  if ! command -v npm >/dev/null 2>&1; then
    echo "error: 'npm' (Node 22+) is required to run check:aislop. Install Node.js and run 'npm ci'." >&2
    exit 2
  fi

  if [ ! -d "$repo_root/node_modules" ]; then
    echo "error: node_modules/ is missing. Run 'npm ci' first so check:aislop can resolve oxlint/@biomejs/biome/knip, then rerun: bash scripts/check_fast_gates.sh" >&2
    exit 2
  fi
fi

# The license gate reads PEKKO_REPO when it is set; the ledger gate always reads pekko/.
if { selected ledger || { selected license && [ -z "${PEKKO_REPO:-}" ]; }; } && [ ! -d "$repo_root/pekko/.git" ] && [ ! -f "$repo_root/pekko/.git" ]; then
  echo "info: pekko/ baseline source not found; preparing via tools/pekko-source/prepare_pekko_source.sh" >&2
  bash tools/pekko-source/prepare_pekko_source.sh
fi

if selected python; then
  echo "==> [1/5] python tests"
  uv run --with pyyaml python3 ledger/tools/goal_complete_gate_test.py
  uv run --with pyyaml python3 ledger/tools/verify_red_test.py
  uv run --with pyyaml python3 ledger/tools/verify_green_test.py
  uv run --with pyyaml python3 ledger/tools/verify_green_test_aislop.py
  uv run --with pyyaml python3 ledger/tools/verify_green_test_crate.py
  uv run --with pyyaml python3 ledger/tools/pekko_baseline_test.py
  uv run --with pyyaml python3 ledger/tools/retired_lineage_test.py
  uv run --with pyyaml python3 ledger/tools/reverify_against_test.py
  uv run --with pyyaml python3 ledger/tools/relocate_nodes_test.py
  uv run --with pyyaml python3 ledger/tools/report_ledger_1to1_test.py
  uv run --with pyyaml python3 ledger/tools/spec_port_gaps_test.py
  uv run --with pyyaml python3 tools/license-headers/classify_file_origin_test.py
  uv run --with pyyaml python3 tools/license-headers/check_changed_origins_test.py
  uv run --with pyyaml python3 tools/license-headers/license_headers_test.py
  uv run --with pyyaml python3 tools/pekko-source/prepare_pekko_source_test.py
  uv run --with pyyaml python3 tools/takt-facets/knowledge_budget_test.py
  uv run python3 tools/merge-gate/review_threads_gate_test.py
  uv run python3 tools/merge-gate/merge_queue_gate_test.py
  uv run python3 scripts/check_src_hygiene_test.py
  uv run python3 scripts/check_ignored_tests_test.py
  uv run python3 scripts/local_rust_pause_guard_test.py
  uv run python3 scripts/pub_api_diff_test.py
  uv run --with pyyaml python3 scripts/check_pekko_differences_test.py
  uv run python3 scripts/check_fast_gates_test.py
  uv run python3 scripts/check_pr_queue_test.py
  uv run python3 scripts/select_rust_scope_test.py
  uv run python3 scripts/compare_test_runs_test.py
  uv run python3 scripts/mbt_test_selection_test.py
  uv run python3 scripts/bug_pr_mbt_test.py
  uv run python3 scripts/bug_pr_shift_left_test.py
  uv run python3 scripts/mbt_registry_test.py
  uv run python3 scripts/mbt_registry.py check
  uv run python3 scripts/check_thread_fix_commits_test.py
  uv run --with pyyaml python3 scripts/workflow_triggers_test.py
  uv run --with pyyaml python3 scripts/check_workflows_test.py
  uv run --with pyyaml python3 scripts/check_workflows.py
fi

if selected ledger; then
  echo "==> [2/5] Pekko baseline & differences"
  uv run --with pyyaml python3 ledger/tools/pekko_baseline.py check-ledger --ledger ledger/nodes.yaml
  uv run python3 ledger/tools/pekko_baseline.py check-refs
  uv run --with pyyaml python3 ledger/tools/relocate_nodes.py check
  uv run --with pyyaml python3 ledger/tools/report_ledger_1to1.py check
  uv run --with pyyaml python3 scripts/check_pekko_differences.py
fi

if selected license; then
  echo "==> [3/5] License headers"
  uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv
  uv run --with pyyaml python3 tools/license-headers/check_changed_origins.py
fi

if selected hygiene; then
  echo "==> [4/5] src hygiene"
  uv run python3 scripts/check_src_hygiene.py
  uv run python3 scripts/check_ignored_tests.py
fi

if selected aislop; then
  echo "==> [5/5] check:aislop"
  npm run check:aislop
fi

echo "fast gates: ALL PASS"
