#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Runs the pre-PR gates locally (fast gates + Rust test/clippy/fmt/no_std/syn-check).
#
# By default only the crates changed since the merge-base with main and the
# crates that depend on them are checked (scripts/select_rust_scope.py), and the
# fast gates are the ones the change affects. --all checks the whole workspace,
# as the PR's CI always does.
#
# At most the number in ~/.config/heavy-queue/slots (default 3) of heavy runs
# proceed at once on the machine; the rest wait in order and print their
# position. Changing that file changes the limit for the runs already waiting.
# FRAKTOR_CHECK_PR_SLOTS only lowers the limit for this run. A run waits through
# the machine's `heavy-queue run` (j5ik2o/heavy-queue, installed by its
# scripts/install.sh), so the queue is shared with the other heavy jobs on the
# machine and judged by its resident decider; a run waits while a
# `heavy-queue run --exclusive` measurement runs. Without heavy-queue on PATH it
# stops and says where to get it (#1657).
# `heavy-queue status` lists the running and waiting runs.
#
# Where heavy-queue-remote-check is on PATH, the run goes to a throwaway
# container on a Spark host instead, and only committed history is sent; it
# falls back to the Mac's queue (with FRAKTOR_CHECK_PR_LOCAL=1) for uncommitted
# files, an unreachable or busy host, low memory, or a run cut short (#1626).
# FRAKTOR_CHECK_PR_LOCAL=1 bash scripts/check_pr.sh runs on the Mac directly.
#
# Usage:
#   bash scripts/check_pr.sh [--all]
#   FRAKTOR_JOBS=2 bash scripts/check_pr.sh
set -euo pipefail
unset CDPATH

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$repo_root"

run_all=false
for arg in "$@"; do
  case "$arg" in
    --all) run_all=true ;;
    *) echo "usage: bash scripts/check_pr.sh [--all]" >&2; exit 2 ;;
  esac
done

if [ -z "${FRAKTOR_CHECK_PR_QUEUED:-}" ]; then
  python3 scripts/local_rust_pause_guard.py

  # A machine with heavy-queue-remote-check (j5ik2o/heavy-queue, remote-check/)
  # runs this script for HEAD in a throwaway container on a Spark host. When it
  # cannot, it comes back here with FRAKTOR_CHECK_PR_LOCAL=1 (#1626).
  if [ -z "${FRAKTOR_CHECK_PR_LOCAL:-}" ] && command -v heavy-queue-remote-check >/dev/null 2>&1; then
    exec heavy-queue-remote-check --repo "$repo_root" "$@"
  fi

  if ! command -v cargo >/dev/null 2>&1; then
    echo "error: 'cargo' is required for Rust gates. Install Rust (rustup) and rerun: bash scripts/check_pr.sh" >&2
    exit 2
  fi

  if ! rustup target list --installed | grep -qx 'thumbv7em-none-eabihf'; then
    echo "error: Rust target 'thumbv7em-none-eabihf' is not installed. Run 'rustup target add thumbv7em-none-eabihf' and rerun: bash scripts/check_pr.sh" >&2
    exit 2
  fi

  export FRAKTOR_CHECK_PR_QUEUED=1
  if command -v heavy-queue >/dev/null 2>&1; then
    exec heavy-queue run -- bash "$repo_root/scripts/check_pr.sh" "$@"
  fi
  echo "error: heavy-queue is not on PATH. Install it from j5ik2o/heavy-queue (bash scripts/install.sh there) and rerun: bash scripts/check_pr.sh" >&2
  exit 2
fi

python3 scripts/local_rust_pause_guard.py
jobs="${FRAKTOR_JOBS:-2}"

# Every run keeps its output and the elapsed time of each stage in
# FRAKTOR_CHECK_PR_LOG_DIR (default ~/.cache/fraktor-rs/check-pr-logs).
log_dir="${FRAKTOR_CHECK_PR_LOG_DIR:-$HOME/.cache/fraktor-rs/check-pr-logs}"
mkdir -p "$log_dir"
log_file="$log_dir/$(date +%Y%m%d-%H%M%S)-$(basename "$repo_root")-$$.log"
exec > >(tee -a "$log_file") 2>&1
echo "check_pr: log $log_file (head $(git rev-parse --short HEAD), FRAKTOR_JOBS=$jobs)"

stage_name=""
stage_started=$SECONDS
stage_times=()
skipped=()
# Every check skipped here still runs in the PR's CI and in merge_group
# (Main PR CI calls ci.yml, whose check job runs all of them, #1502).
skipped_report="$(mktemp)"
end_stage() {
  if [ -n "$stage_name" ]; then
    stage_times+=("$((SECONDS - stage_started))s  $stage_name")
    echo "<== $stage_name: $((SECONDS - stage_started))s"
  fi
  stage_name=""
}
stage() {
  end_stage
  stage_name="$1"
  stage_started=$SECONDS
  echo "==> $1"
}
skip() {
  skipped+=("$1: $2")
  echo "--- skipped $1: $2"
}
report_stages() {
  local status=$?
  end_stage
  echo "check_pr: stage times (exit $status, total ${SECONDS}s, log $log_file)"
  local line
  for line in "${stage_times[@]}"; do
    echo "  $line"
  done
  while IFS= read -r line; do
    skipped+=("$line")
  done < "$skipped_report"
  rm -f "$skipped_report"
  if [ "${#skipped[@]}" -gt 0 ]; then
    echo "check_pr: skipped here; the PR's CI and merge_group run them (scope: ${scope-unknown})"
    for line in "${skipped[@]}"; do
      echo "  $line"
    done
  fi
}
trap report_stages EXIT

if $run_all; then
  scope=all
else
  stage "select scope"
  scope="$(python3 scripts/select_rust_scope.py)"
fi

stage "fast gates"
if [ "$scope" = all ]; then
  bash scripts/check_fast_gates.sh --all
elif [ -z "$scope" ] || [ "$scope" = syn-check ]; then
  # aislop runs cargo clippy on the whole workspace, which neither a change
  # without Rust nor one to tools/syn-check alone needs.
  if [[ " $(python3 scripts/select_fast_gates.py) " == *" aislop "* ]]; then
    reason="no Rust input changed"
    [ "$scope" = syn-check ] && reason="only tools/syn-check changed"
    skip "check:aislop" "$reason, and aislop runs cargo clippy on the whole workspace"
  fi
  FAST_GATES_SKIPPED_REPORT="$skipped_report" bash scripts/check_fast_gates.sh --skip-aislop
else
  FAST_GATES_SKIPPED_REPORT="$skipped_report" bash scripts/check_fast_gates.sh
fi

in_scope() {
  [ "$scope" = all ] || [[ " $scope " == *" $1 "* ]]
}

rust_stages=(
  "[rust 1/7] cargo fmt --check"
  "[rust 2/7] cargo clippy"
  "[rust 3/7] cargo test"
  "[rust 3/7] crate dependencies and tools tests"
  "[rust 4/7] cargo check (no_std, thumbv7em)"
  "[rust 5/7] no-std reentry verify (#689)"
  "[rust 6/7] syn-check tests"
  "[rust 7/7] syn checker"
)

if [ -z "$scope" ]; then
  for name in "${rust_stages[@]}"; do
    skip "$name" "no Rust input changed"
  done
  echo "pre-PR gates: no Rust input changed; ALL PASS (run with --all to check the whole workspace)"
  exit 0
fi

syn_checker() {
  stage "[rust 7/7] syn checker"
  for dir in "${crate_dirs[@]}"; do
    if ! output="$(cargo run -j "$jobs" --quiet --release --locked --manifest-path tools/syn-check/Cargo.toml -- --format json "${dir%/}" 2>&1)"; then
      printf '%s\n' "$output" >&2
      exit 1
    fi
  done
}

if [ "$scope" = syn-check ]; then
  # Only tools/syn-check changed: its tests, then its checks of every crate.
  crate_dirs=(crates/*/)
  for name in "${rust_stages[@]:0:6}"; do
    skip "$name" "only tools/syn-check changed"
  done
  stage "[rust 6/7] syn-check tests"
  cargo test -j "$jobs" --quiet --locked --manifest-path tools/syn-check/Cargo.toml
  syn_checker
  echo "pre-PR gates: ALL PASS (scope: syn-check)"
  exit 0
fi

stage "[rust 1/7] cargo fmt --check"
cargo fmt --all -- --check

if [ "$scope" = all ]; then
  packages=(--workspace)
  crate_dirs=(crates/*/)
else
  echo "==> scope: $scope (run with --all to check the whole workspace)"
  packages=()
  crate_dirs=()
  for package in $scope; do
    packages+=(-p "$package")
    crate_dirs+=("crates/$package/")
  done
fi

stage "[rust 2/7] cargo clippy"
cargo clippy -j "$jobs" "${packages[@]}" --all-targets -- -D warnings
if in_scope fraktor-actor; then
  cargo clippy -j "$jobs" --locked -p fraktor-actor --features tokio --test port_contract -- -D warnings
  cargo clippy -j "$jobs" --locked -p fraktor-actor --features tracing --lib --test slf4j_logger_spec --test tracing_logger_callsite_limit_test --test tracing_logger_marker_replay_test --test tracing_logger_test -- -D warnings
fi

stage "[rust 3/7] cargo test"
cargo test -j "$jobs" --locked "${packages[@]}"
if in_scope fraktor-actor; then
  cargo test -j "$jobs" --locked -p fraktor-actor --features tokio --test port_contract
  cargo test -j "$jobs" --locked -p fraktor-actor --features tracing --lib --test slf4j_logger_spec --test tracing_logger_callsite_limit_test --test tracing_logger_marker_replay_test --test tracing_logger_test
fi
stage "[rust 3/7] crate dependencies and tools tests"
python3 scripts/check_crate_dependencies_test.py
python3 scripts/check_crate_dependencies.py
# The kernel's domain crate builds without std on its own (#1760).
cargo check -j "$jobs" -p fraktor-actor-kernel-domain --target thumbv7em-none-eabihf
cargo test -j "$jobs" --locked --manifest-path tools/actor-architecture/Cargo.toml
cargo test -j "$jobs" --locked --manifest-path tools/lock-discipline-trial/Cargo.toml
cargo check -j "$jobs" --locked --manifest-path tools/lock-discipline-trial/Cargo.toml --lib --target thumbv7em-none-eabihf

if in_scope fraktor-actor; then
  stage "[rust 4/7] cargo check (no_std, thumbv7em)"
  cargo check -j "$jobs" -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf

  stage "[rust 5/7] no-std reentry verify (#689)"
  cargo test -j "$jobs" --locked --manifest-path tools/no-std-reentry-verify/Cargo.toml
  cargo test -j "$jobs" --locked --manifest-path tools/no-std-reentry-verify/Cargo.toml --features std
  cargo check -j "$jobs" --locked --manifest-path tools/no-std-reentry-verify/Cargo.toml --target thumbv7em-none-eabihf
else
  skip "${rust_stages[4]}" "fraktor-actor is not in the scope"
  skip "${rust_stages[5]}" "fraktor-actor is not in the scope"
fi

if [ "$scope" = all ]; then
  stage "[rust 6/7] syn-check tests"
  cargo test -j "$jobs" --quiet --locked --manifest-path tools/syn-check/Cargo.toml
else
  skip "${rust_stages[6]}" "tools/syn-check did not change"
fi

syn_checker

echo "pre-PR gates: ALL PASS (scope: $scope)"
