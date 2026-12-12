#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
phase_dir="$RUNNER_TEMP/mbt-measure/phase"
evaluator="$QUINT_HOME/rust-evaluator-v0.8.0/quint_evaluator"
real_evaluator="$phase_dir/quint_evaluator.real"

python3 "$phase_dir/setup-cli.py" "$PWD/node_modules/@informalsystems/quint/dist/src/cliReporting.js"
mv "$evaluator" "$real_evaluator"
chmod 755 "$phase_dir/process.py" "$phase_dir/rustc.py"
mkdir "$phase_dir/bin"
ln -s "$phase_dir/process.py" "$phase_dir/bin/quint"
ln -s "$phase_dir/process.py" "$evaluator"
sha256sum "$real_evaluator"

# Ensure the restored cache cannot supply the uninstrumented dependency.
for manifest in Cargo.toml tools/kernel-source-tests/Cargo.toml; do
  if [ -d "$(dirname "$manifest")/target/debug" ]; then
    cargo clean --locked --manifest-path "$manifest" -p quint-connect
  fi
done

case "$FRAKTOR_MBT_CACHE_MODE" in
  on|off) ;;
  *) exit 2 ;;
esac
cache_dir=$(mktemp -d "$RUNNER_TEMP/mbt-node-cache.XXXXXX")
printf 'MBT module compile cache %s, initial files 0\n' "$FRAKTOR_MBT_CACHE_MODE"

{
  echo "FRAKTOR_PHASE_DIR=$phase_dir"
  echo "FRAKTOR_PHASE_WORKSPACE=$PWD"
  echo "FRAKTOR_MBT_CACHE_MODE=$FRAKTOR_MBT_CACHE_MODE"
  echo "FRAKTOR_MBT_CACHE_DIR=$cache_dir"
  echo "FRAKTOR_PHASE_NODE=$(command -v node)"
  echo "FRAKTOR_PHASE_QUINT=$PWD/node_modules/.bin/quint"
  echo "FRAKTOR_PHASE_EVAL=$real_evaluator"
  echo "FRAKTOR_PHASE_ORIGINAL_WRAPPER=${RUSTC_WRAPPER:-}"
  echo "RUSTC_WRAPPER=$phase_dir/rustc.py"
} >> "$GITHUB_ENV"
