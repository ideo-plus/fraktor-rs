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

bash scripts/check_fast_gates.sh

if ! command -v cargo >/dev/null 2>&1; then
  echo "error: 'cargo' is required for Rust gates. Install Rust (rustup) and rerun: bash scripts/check_pr.sh" >&2
  exit 2
fi

if ! rustup target list --installed | grep -qx 'thumbv7em-none-eabihf'; then
  echo "error: Rust target 'thumbv7em-none-eabihf' is not installed. Run 'rustup target add thumbv7em-none-eabihf' and rerun: bash scripts/check_pr.sh" >&2
  exit 2
fi

echo "==> [rust 1/6] cargo fmt --check"
cargo fmt --all -- --check

echo "==> [rust 2/6] cargo clippy"
cargo clippy -j "$jobs" --workspace --all-targets -- -D warnings

echo "==> [rust 3/6] cargo test"
cargo test -j "$jobs" --workspace

echo "==> [rust 4/6] cargo check (no_std, thumbv7em)"
cargo check -j "$jobs" -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf

echo "==> [rust 5/6] syn-check tests"
cargo test -j "$jobs" --quiet --locked --manifest-path tools/syn-check/Cargo.toml

echo "==> [rust 6/6] syn checker"
for dir in crates/*/; do
  if ! output="$(cargo run -j "$jobs" --quiet --release --locked --manifest-path tools/syn-check/Cargo.toml -- --format json "${dir%/}" 2>&1)"; then
    printf '%s\n' "$output" >&2
    exit 1
  fi
done

echo "pre-PR gates: ALL PASS"
