#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Runs the pre-PR gates locally (fast gates + Rust test/clippy/fmt/no_std/syn-check,
# and the jobs of ci.yml outside its check job that a Spark host can run).
#
# By default only the crates changed since the merge-base with main and the
# crates that depend on them are checked (scripts/select_rust_scope.py), the
# fast gates are the ones the change affects, and the jobs outside the check
# job are the ones whose inputs changed (scripts/select_check_pr_jobs.py, #1960).
# --all checks the whole workspace and runs every job, as merge_group does.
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
# The lists of the tests each wrapped cargo test selects, for "MBT replays are selected" (#922, #1960).
mbt_lists="$(mktemp -d)"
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
  rm -rf "$mbt_lists"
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
all_jobs="$(python3 scripts/select_check_pr_jobs.py --scope all)"
selected_jobs="$(python3 scripts/select_check_pr_jobs.py --scope "$scope")"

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

# A cargo test of a CI step, wrapped as ci.yml wraps it, so that the step's
# check of the MBT replays reads what it selects (scripts/mbt_test_selection.py).
mbt_run() {
  local job=$1 step=$2
  shift 2
  python3 scripts/mbt_test_selection.py --lists "$mbt_lists" --job "$job" run --step "$step" -- "$@"
}
# "MBT replays are selected" of a job; the extra arguments narrow it to the packages built here.
mbt_check() {
  local job=$1
  shift
  stage "MBT replays are selected ($job)"
  python3 scripts/mbt_test_selection.py --lists "$mbt_lists" --job "$job" check "$@"
}

# The jobs of ci.yml outside the check job (#1960). Since #1778 a PR to main
# runs none of them, so each runs here when its inputs changed. The job's
# workspace builds in a directory of its own under target/, which a Spark
# host keeps between runs. scripts/check_workflows_check_pr.py's JOBS says
# where each job of ci.yml runs before merge_group.
for job in $all_jobs; do
  [[ " $selected_jobs " == *" $job "* ]] || skip "[jobs] $job" "no input of the job changed"
done
in_job() {
  [[ " $selected_jobs " == *" $1 "* ]]
}

if in_job kernel-no-std; then
  stage "[jobs] kernel-no-std (#964, #950)"
  kernel_tests="$repo_root/target/kernel-source-tests"
  CARGO_TARGET_DIR="$kernel_tests" cargo test -j "$jobs" --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support
  CARGO_TARGET_DIR="$kernel_tests" mbt_run kernel-no-std "kernel unit tests with the blocking waits (#950)" cargo test -j "$jobs" --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support,blocking-api
  mbt_check kernel-no-std
fi

# condition-one-coverage and fsm-timer-scan-coverage read the same test
# binary, built once with coverage. A failure to add llvm-tools fails the stage.
if in_job condition-one-coverage || in_job fsm-timer-scan-coverage; then
  stage "[jobs] kernel-source-tests with coverage (build)"
  if ! command -v jq >/dev/null 2>&1; then
    echo "error: 'jq' is required to find the test binary built with coverage. Install it and rerun: bash scripts/check_pr.sh" >&2
    exit 2
  fi
  rustup component add llvm-tools
  coverage_dir="$repo_root/target/kernel-coverage"
  # Each run reads fresh profiles, as CI's empty directory gives it.
  rm -rf "$coverage_dir/condition-one-profiles" "$coverage_dir/fsm-timer-profiles"
  coverage_binary="$(RUSTFLAGS="-C instrument-coverage" CARGO_TARGET_DIR="$coverage_dir" cargo test -j "$jobs" --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support,blocking-api --no-run --message-format=json \
    | jq -r 'select(.reason == "compiler-artifact" and .profile.test == true and .target.name == "kernel_source_tests") | .executable')"
  test -x "$coverage_binary"
fi
if in_job condition-one-coverage; then
  stage "[jobs] condition-one-coverage (#985)"
  python3 scripts/condition_one_coverage.py --binary "$coverage_binary" --out "$coverage_dir/condition-one-profiles"
fi
if in_job fsm-timer-scan-coverage; then
  stage "[jobs] fsm-timer-scan-coverage"
  python3 scripts/fsm_timer_scan_coverage.py --binary "$coverage_binary" --out "$coverage_dir/fsm-timer-profiles"
fi

if in_job id-allocator; then
  stage "[jobs] id-allocator (host, #525)"
  irq_model=scripts/issue-263/irq-model/Cargo.toml
  CARGO_TARGET_DIR="$repo_root/target/irq-model" cargo test -j "$jobs" --locked --manifest-path "$irq_model"
  # The armv5te half runs once the machine has its linker and qemu-user, and
  # then its line in MERGE_GROUP_ONLY has to go.
  armv5te="cargo test --locked --manifest-path $irq_model --target armv5te-unknown-linux-gnueabi"
  if command -v arm-linux-gnueabi-gcc >/dev/null 2>&1 && command -v qemu-arm >/dev/null 2>&1; then
    stage "[jobs] id-allocator (armv5te under qemu-user)"
    rustup target add armv5te-unknown-linux-gnueabi
    if rustc --print cfg --target armv5te-unknown-linux-gnueabi | grep -qx 'target_has_atomic="64"'; then
      echo "error: armv5te-unknown-linux-gnueabi has 64-bit atomics, so it does not build the counter" >&2
      exit 1
    fi
    CARGO_TARGET_ARMV5TE_UNKNOWN_LINUX_GNUEABI_LINKER=arm-linux-gnueabi-gcc \
      CARGO_TARGET_ARMV5TE_UNKNOWN_LINUX_GNUEABI_RUNNER="qemu-arm -L /usr/arm-linux-gnueabi" \
      CARGO_TARGET_DIR="$repo_root/target/irq-model" cargo test -j "$jobs" --locked --manifest-path "$irq_model" --target armv5te-unknown-linux-gnueabi
    if python3 scripts/check_workflows_check_pr.py --merge-group-only "$armv5te"; then
      echo "error: \`$armv5te\` ran here; remove it from MERGE_GROUP_ONLY in scripts/check_workflows_check_pr.py" >&2
      exit 1
    fi
  else
    skip "[jobs] id-allocator (armv5te under qemu-user)" "飛ばした（Spark の image に qemu-user と armv5te のリンカが無い。j5ik2o/heavy-queue#15）"
  fi
fi

# The link checks build workspaces of their own whose paths they read, so
# they build in place, with the default target directory.
if in_job execution-host-link-check; then
  stage "[jobs] execution-host-link-check (#946)"
  CARGO_BUILD_JOBS="$jobs" python3 tools/execution-host-link-check/check_test.py
  CARGO_BUILD_JOBS="$jobs" python3 tools/execution-host-link-check/check.py
fi
if in_job embedded-link-check; then
  stage "[jobs] embedded-link-check (#1013)"
  CARGO_BUILD_JOBS="$jobs" python3 tools/embedded-link-check/check_test.py
  CARGO_BUILD_JOBS="$jobs" python3 tools/embedded-link-check/check.py
fi

# The stages before the syn-check ones; a change to tools/syn-check alone skips them.
rust_stages=(
  "[rust 1/7] cargo fmt --check"
  "[rust 2/7] cargo clippy"
  "[rust 2/7] cargo clippy (kernel crate alone, #950)"
  "[rust 3/7] cargo test"
  "[rust 3/7] crate dependencies and tools tests"
  "[rust 4/7] cargo check (no_std, thumbv7em)"
  "[rust 4/7] no-test-support verify (#440)"
  "[rust 5/7] no-std reentry verify (#689)"
)
syn_check_stages=(
  "[rust 6/7] syn-check tests"
  "[rust 6/7] syn checker at the base"
  "[rust 7/7] syn checker"
)

if [ -z "$scope" ]; then
  for name in "${rust_stages[@]}" "${syn_check_stages[@]}"; do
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

# The checker of main's tip judges the crates, as merge_group's
# `syn checker at the base` does with the group's base (#1044). Its worktree lives in a temporary
# directory and is removed on the way out, failed or not.
syn_checker_at_base() {
  stage "[rust 6/7] syn checker at the base"
  local base
  base="$(git rev-parse --verify refs/remotes/origin/main 2>/dev/null || git rev-parse --verify refs/heads/main)"
  (
    work="$(mktemp -d)"
    trap 'git worktree remove --force "$work/syn-check-base-$base" 2>/dev/null || true; rm -rf "$work"' EXIT
    RUNNER_TEMP="$work" bash scripts/syn_check_at_base.sh "$base"
  )
}

if [ "$scope" = syn-check ]; then
  # Only tools/syn-check changed: its tests, then its checks of every crate.
  crate_dirs=(crates/*/)
  for name in "${rust_stages[@]}"; do
    skip "$name" "only tools/syn-check changed"
  done
  stage "[rust 6/7] syn-check tests"
  cargo test -j "$jobs" --quiet --locked --manifest-path tools/syn-check/Cargo.toml
  syn_checker_at_base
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

# The kernel crate is one a user can depend on alone (#950); the clippy above
# builds it with the features the workspace unifies, these with each set a
# user can select (#1956).
if in_scope fraktor-actor-kernel; then
  stage "[rust 2/7] cargo clippy (kernel crate alone, #950)"
  cargo clippy -j "$jobs" -p fraktor-actor-kernel --all-targets -- -D warnings
  cargo clippy -j "$jobs" -p fraktor-actor-kernel --all-targets --features test-support -- -D warnings
  cargo clippy -j "$jobs" -p fraktor-actor-kernel --all-targets --features test-support,blocking-api -- -D warnings
else
  skip "${rust_stages[2]}" "fraktor-actor-kernel is not in the scope"
fi

stage "[rust 3/7] cargo test"
mbt_run check "cargo test" cargo test -j "$jobs" --locked "${packages[@]}"
if in_scope fraktor-actor; then
  mbt_run check "cargo test (port contracts with tokio)" cargo test -j "$jobs" --locked -p fraktor-actor --features tokio --test port_contract
  mbt_run check "cargo test (tracing logger)" cargo test -j "$jobs" --locked -p fraktor-actor --features tracing --lib --test slf4j_logger_spec --test tracing_logger_callsite_limit_test --test tracing_logger_marker_replay_test --test tracing_logger_test
fi
# A scoped run checks the replays of the packages it tested.
if [ "$scope" = all ]; then
  mbt_check check
else
  mbt_check check $(printf -- '--package %s ' $scope)
fi
stage "[rust 3/7] crate dependencies and tools tests"
python3 scripts/check_crate_dependencies_test.py
python3 scripts/check_crate_dependencies.py
python3 scripts/check_execution_host_definers_test.py
python3 scripts/check_execution_host_definers.py
python3 scripts/check_kernel_source_tests_manifest_test.py
python3 scripts/check_kernel_source_tests_manifest.py
if git grep -n -I -i -E '(//[/!]?|/\*[*!]?)[[:space:]]*syn-check:|^[[:space:]]*(\*[[:space:]]*)?syn-check:' -- 'crates/*.rs' 'crates/**/*.rs'; then
  echo 'error: syn-check suppression comments are forbidden (#1044). Fix the structure the rule is about.' >&2
  exit 1
fi
cargo test -j "$jobs" --locked --manifest-path tools/actor-architecture/Cargo.toml
cargo test -j "$jobs" --locked --manifest-path tools/lock-discipline-trial/Cargo.toml
cargo check -j "$jobs" --locked --manifest-path tools/lock-discipline-trial/Cargo.toml --lib --target thumbv7em-none-eabihf

# A warning fails the build without std, as in merge_group (#1041).
stage "[rust 4/7] cargo check (no_std, thumbv7em)"
if in_scope fraktor-actor-port; then
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor-port --target thumbv7em-none-eabihf
fi
# The kernel's domain crate builds without std on its own (#1760).
RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor-kernel-domain --target thumbv7em-none-eabihf
if in_scope fraktor-actor-kernel; then
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor-kernel --target thumbv7em-none-eabihf
  cargo check -j "$jobs" -p fraktor-actor-kernel --features blocking-api --target thumbv7em-none-eabihf
fi
if in_scope fraktor-actor; then
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf
fi
if in_scope fraktor-actor-typed; then
  RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor-typed --target thumbv7em-none-eabihf
fi

if in_scope fraktor-actor; then
  # fraktor-actor without test-support, in a crate outside the workspace (#440, #946).
  stage "[rust 4/7] no-test-support verify (#440)"
  verify=tools/no-test-support-verify/Cargo.toml
  if cargo tree --locked -e features -i fraktor-actor --manifest-path "$verify" | grep -F '"test-support"'; then
    echo "error: fraktor-actor is built with test-support in the verify crate" >&2
    exit 1
  fi
  if cargo tree --locked -e normal --no-default-features --manifest-path "$verify" | grep -F fraktor-actor-adaptor-std; then
    echo "error: fraktor-actor-adaptor-std is in the graph of the bundle without std" >&2
    exit 1
  fi
  if ! cargo tree --locked -e normal --manifest-path "$verify" | grep -qF fraktor-actor-adaptor-std; then
    echo "error: fraktor-actor-adaptor-std is missing from the graph of the default bundle" >&2
    exit 1
  fi
  cargo check -j "$jobs" --locked --manifest-path "$verify" --no-default-features
  cargo test -j "$jobs" --locked --manifest-path "$verify"
  cargo test -j "$jobs" --locked --manifest-path "$verify" --features with-test-support
  cargo test -j "$jobs" --locked --manifest-path "$verify" --no-default-features
  cargo check -j "$jobs" -p fraktor-actor --no-default-features --features test-support

  stage "[rust 5/7] no-std reentry verify (#689)"
  mbt_run no-std-reentry "no-std reentry verify (#689)" cargo test -j "$jobs" --locked --manifest-path tools/no-std-reentry-verify/Cargo.toml
  mbt_run no-std-reentry "no-std reentry verify (#689)" cargo test -j "$jobs" --locked --manifest-path tools/no-std-reentry-verify/Cargo.toml --features std
  cargo check -j "$jobs" --locked --manifest-path tools/no-std-reentry-verify/Cargo.toml --target thumbv7em-none-eabihf
  mbt_check no-std-reentry
else
  skip "${rust_stages[6]}" "fraktor-actor is not in the scope"
  skip "${rust_stages[7]}" "fraktor-actor is not in the scope"
fi

if [ "$scope" = all ]; then
  stage "[rust 6/7] syn-check tests"
  cargo test -j "$jobs" --quiet --locked --manifest-path tools/syn-check/Cargo.toml
  syn_checker_at_base
else
  skip "${syn_check_stages[0]}" "tools/syn-check did not change"
  skip "${syn_check_stages[1]}" "tools/syn-check did not change"
fi

syn_checker

echo "pre-PR gates: ALL PASS (scope: $scope)"
