#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
mode=$1
root="$MBT_PAIR_ROOT"
trial="$root/current"
measure="$root/tools/measure"
log="$MBT_ARM_EVIDENCE"
timed() {
    local stage=$1
    shift
    MBT_MEASURE_GROUP="$stage" "$measure" "$@"
}

test "$(taskset -pc "$$" | awk '{print $NF}')" = "$MBT_PAIR_AFFINITY"
cat /proc/sys/kernel/random/boot_id
uptime
export RUNNER_TEMP="$trial/runner"
export CARGO_HOME="$trial/cargo"
export npm_config_cache="$trial/npm"
export QUINT_HOME="$trial/quint"
export RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}"
export CARGO_INCREMENTAL=0
unset NODE_OPTIONS NODE_COMPILE_CACHE NODE_DISABLE_COMPILE_CACHE RUSTC_WRAPPER RUSTC_WORKSPACE_WRAPPER CARGO_TARGET_DIR
mkdir "$RUNNER_TEMP" "$CARGO_HOME" "$npm_config_cache" "$QUINT_HOME" "$trial/bin"
mkdir "$log/selection-inputs"
ln -s "$log/selection-inputs" "$RUNNER_TEMP/mbt-test-lists"
ln -s "$measure" "$trial/bin/cargo"
ln -s "$measure" "$trial/bin/replay"

printf 'MBT_STAGE checkout\n'
timed checkout bash -c 'git clone -q --shared --no-checkout "$1" "$2" && git -C "$2" -c advice.detachedHead=false checkout --detach "$3"' \
    checkout "$GITHUB_WORKSPACE" "$trial/source" "$MBT_SOURCE_SHA"
cd "$trial/source"
test "$(git rev-parse HEAD)" = "$MBT_SOURCE_SHA"
printf 'MBT source SHA: %s\n' "$(git rev-parse HEAD)"
export MBT_ARM_SOURCE="$PWD"

printf 'MBT_STAGE restore\n'
timed restore bash -c '
    (cd "$1" && sha256sum -c seeds.sha256)
    tar -xf "$1/cargo.tar" -C "$CARGO_HOME"
    tar -xf "$1/npm.tar" -C "$npm_config_cache"
    tar -xf "$1/evaluator.tar" -C "$QUINT_HOME"
    tar -xf "$1/target.tar"
' restore "$root"
if [[ "$MBT_CACHE_CONDITION" == cold ]]; then
    test -z "$(ls -A "$CARGO_HOME")"
    test -z "$(ls -A "$npm_config_cache")"
    test -z "$(ls -A "$QUINT_HOME")"
    test ! -e target
    test ! -e tools/kernel-source-tests/target
fi
printf 'MBT_STAGE npm\n'
timed npm npm ci
printf 'MBT_STAGE evaluator\n'
timed evaluator-preparation bash "$root/tools/evaluator.sh"
node -p 'require("@informalsystems/quint/package.json").version' | tee "$log/quint-version.txt"
test "$(cat "$log/quint-version.txt")" = 0.35.0
sha256sum "$(realpath node_modules/.bin/quint)" > "$log/cli-before.sha256"

printf 'MBT_STAGE frontend\n'
if [[ "$mode" == reuse ]]; then
    timed frontend env GITHUB_ENV="$trial/frontend.env" bash "$root/tools/frontend/enable.sh"
    while IFS='=' read -r key value; do export "$key=$value"; done < "$trial/frontend.env"
    test -z "$(ls -A "$FRAKTOR_QUINT_FRONTEND_DIR")"
    printf 'Frontend cache reuse starts empty: %s\n' "$FRAKTOR_QUINT_FRONTEND_DIR"
fi
export NODE_OPTIONS="${NODE_OPTIONS:-}${NODE_OPTIONS:+ }--require=$root/tools/observe.cjs"
export MBT_CLI_REAL
MBT_CLI_REAL=$(realpath node_modules/.bin/quint)
export MBT_MEASURE_REAL_CARGO
MBT_MEASURE_REAL_CARGO=$(command -v cargo)
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER="$trial/bin/replay"
export PATH="$PWD/node_modules/.bin:$trial/bin:$PATH"
export GITHUB_STEP_SUMMARY="$log/selection.md"

printf 'MBT_STAGE kernel\n'
MBT_MEASURE_GROUP=kernel python3 scripts/mbt_test_selection.py --job quint run --step "quint-connect MBT" -- cargo test --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support,blocking-api _mbt_test:: -- --ignored
printf 'MBT_STAGE testkit\n'
MBT_MEASURE_GROUP=testkit python3 scripts/mbt_test_selection.py --job quint run --step "quint-connect MBT" -- cargo test -p fraktor-testkit --lib _mbt_test:: -- --ignored
printf 'MBT_STAGE actor-selection\n'
MBT_MEASURE_GROUP=actor-selection python3 scripts/mbt_test_selection.py --job quint run --step "ActorSelection ask and resolve_one MBT" -- cargo test -p fraktor-actor --test actor_selection_ask_mbt -- --ignored
printf 'MBT_STAGE selection\n'
timed selection python3 scripts/mbt_test_selection.py --job quint check
printf 'ran=true\n'
sha256sum "$MBT_CLI_REAL" | cmp "$log/cli-before.sha256"
test -z "$(git status --porcelain --untracked-files=no)"
