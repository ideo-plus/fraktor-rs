#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Runs all pre-PR gates locally (fast gates + Rust test/clippy/fmt/no_std/syn-check).
#
# Usage:
#   bash scripts/check_pr.sh
#   FRAKTOR_JOBS=2 bash scripts/check_pr.sh
set -euo pipefail
unset CDPATH

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$repo_root"

jobs="${FRAKTOR_JOBS:-2}"

bash scripts/check_fast_gates.sh --all

if ! command -v cargo >/dev/null 2>&1; then
  echo "error: 'cargo' is required for Rust gates. Install Rust (rustup) and rerun: bash scripts/check_pr.sh" >&2
  exit 2
fi

if ! rustup target list --installed | grep -qx 'thumbv7em-none-eabihf'; then
  echo "error: Rust target 'thumbv7em-none-eabihf' is not installed. Run 'rustup target add thumbv7em-none-eabihf' and rerun: bash scripts/check_pr.sh" >&2
  exit 2
fi

echo "==> [rust 1/7] cargo fmt --check"
cargo fmt --all -- --check

echo "==> [rust 2/7] cargo clippy"
cargo clippy -j "$jobs" --workspace --all-targets -- -D warnings
cargo clippy -j "$jobs" --locked -p fraktor-actor --features tokio --test port_contract -- -D warnings

echo "==> [rust 3/7] cargo test"
cargo test -j "$jobs" --locked --workspace
cargo test -j "$jobs" --locked -p fraktor-actor --features tokio --test port_contract
python3 scripts/check_crate_dependencies_test.py
python3 scripts/check_crate_dependencies.py
cargo test -j "$jobs" --locked --manifest-path tools/actor-architecture/Cargo.toml
cargo test -j "$jobs" --locked --manifest-path tools/lock-discipline-trial/Cargo.toml
cargo check -j "$jobs" --locked --manifest-path tools/lock-discipline-trial/Cargo.toml --lib --target thumbv7em-none-eabihf

echo "==> [rust 4/7] cargo check (no_std, thumbv7em)"
cargo check -j "$jobs" -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf

echo "==> [rust 5/7] no-std reentry verify (#689)"
cargo test -j "$jobs" --locked --manifest-path tools/no-std-reentry-verify/Cargo.toml
cargo test -j "$jobs" --locked --manifest-path tools/no-std-reentry-verify/Cargo.toml --features std
cargo check -j "$jobs" --locked --manifest-path tools/no-std-reentry-verify/Cargo.toml --target thumbv7em-none-eabihf

echo "==> [rust 6/7] syn-check tests"
cargo test -j "$jobs" --quiet --locked --manifest-path tools/syn-check/Cargo.toml

echo "==> [rust 7/7] syn checker"
for dir in crates/*/; do
  if ! output="$(cargo run -j "$jobs" --quiet --release --locked --manifest-path tools/syn-check/Cargo.toml -- --format json "${dir%/}" 2>&1)"; then
    printf '%s\n' "$output" >&2
    exit 1
  fi
done

# lock-callback is off by default while main still has violations (#1266).
# Its violations are listed as warnings and do not fail the gates.
echo "==> syn checker warnings (lock-callback, not a gate)"
for dir in crates/*/; do
  cargo run -j "$jobs" --quiet --release --locked --manifest-path tools/syn-check/Cargo.toml -- --rules lock-callback --format text "${dir%/}" || true
done

echo "pre-PR gates: ALL PASS"
