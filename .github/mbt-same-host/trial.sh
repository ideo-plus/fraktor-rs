#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
mode=$1
pair="$MBT_PAIR_ROOT"
trial="$pair/current"
python3 - <<'PY'
import os

assert sorted(os.sched_getaffinity(0)) == list(map(int, os.environ["MBT_PAIR_CPUS"].split(",")))
PY
"$pair/tools/measure" snapshot setup-start
printf 'MBT_STAGE %s prepare\n' "$mode"
printf 'MEASUREMENT_MODE %s\n' "$mode"
cat /proc/sys/kernel/random/boot_id
taskset -pc "$$"
uptime

export RUNNER_TEMP="$trial/runner"
export CARGO_HOME="$trial/cargo"
export npm_config_cache="$trial/npm"
export QUINT_HOME="$trial/quint"
export RUSTUP_HOME="${RUSTUP_HOME:-$HOME/.rustup}"
unset NODE_COMPILE_CACHE NODE_DISABLE_COMPILE_CACHE RUSTC_WRAPPER RUSTC_WORKSPACE_WRAPPER CARGO_TARGET_DIR
mkdir "$RUNNER_TEMP" "$CARGO_HOME" "$npm_config_cache" "$QUINT_HOME"
(
    cd "$pair"
    sha256sum -c seeds.sha256
)
git clone -q --shared --no-checkout "$GITHUB_WORKSPACE" "$trial/source"
cd "$trial/source"
git -c advice.detachedHead=false checkout --detach "$MBT_SOURCE_SHA"
printf 'MBT source SHA: %s\n' "$(git rev-parse HEAD)"
tar -xf "$pair/cargo.tar" -C "$CARGO_HOME"
tar -xf "$pair/target.tar"
test -z "$(ls -A "$npm_config_cache")"
test -z "$(ls -A "$QUINT_HOME")"
test ! -e node_modules
printf 'Cold measurement: npm cache empty; evaluator cache empty\n'
test "$(npm config get cache)" = "$npm_config_cache"
npm ci

version=$(node -p "require('@informalsystems/quint/dist/src/rust/binaryManager.js').QUINT_EVALUATOR_VERSION")
test "$version" = v0.8.0
archive="$RUNNER_TEMP/quint_evaluator.tar.gz"
for attempt in 1 2 3; do
    if timeout --foreground 120s gh release download "evaluator/$version" -R informalsystems/quint \
            --pattern quint_evaluator-x86_64-unknown-linux-gnu.tar.gz --output "$archive" --clobber \
        && printf '774020b648a887f511d040fd564a8223c62a996b80f8dc50ea24d8630235be51  %s\n' "$archive" | sha256sum -c -; then
        break
    fi
    printf 'Quint evaluator fetch failed (attempt %s)\n' "$attempt" >&2
    if [[ "$attempt" = 3 ]]; then
        exit 1
    fi
    sleep "$((attempt * 10))"
done
evaluator_dir="$QUINT_HOME/rust-evaluator-$version"
mkdir "$evaluator_dir"
tar -xzf "$archive" -C "$evaluator_dir"
printf 'e9ddf0b63e9275b8684fb5b3a12f1f3e960851610260853ece9ffdea6c0857c0  %s/quint_evaluator\n' "$evaluator_dir" | sha256sum -c -

measure="$RUNNER_TEMP/mbt-measure"
mkdir "$measure"
cp -R "$pair/tools/phase" "$measure/phase"
install -m 755 "$pair/tools/measure" "$measure/measure"
ln -s "$measure/measure" "$measure/cargo"
ln -s "$measure/measure" "$measure/replay"
export MBT_MEASURE_REAL_CARGO
MBT_MEASURE_REAL_CARGO=$(command -v cargo)
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER="$measure/replay"
FRAKTOR_MBT_CACHE_MODE=off GITHUB_ENV="$trial/measure.env" bash "$measure/phase/setup.sh"
while IFS='=' read -r key value; do
    export "$key=$value"
done < "$trial/measure.env"
export PATH="$measure/phase/bin:$PWD/node_modules/.bin:$measure:$PATH"

cache="$trial/frontend-cache"
mkdir "$cache"
test -z "$(ls -A "$cache")"
printf 'Frontend cache %s, initial files 0\n' "$mode"
export FRAKTOR_FRONTEND_CACHE=
if [[ "$mode" == reuse ]]; then
    FRAKTOR_FRONTEND_CACHE="$cache"
fi
export NODE_OPTIONS="--require=$pair/tools/frontend.cjs"
export FRAKTOR_FRONTEND_BUILD
FRAKTOR_FRONTEND_BUILD="$(sha256sum package-lock.json "$pair/tools/frontend.cjs")"
printf 'Frontend input namespace: %s\n' "$FRAKTOR_FRONTEND_BUILD"

printf 'MBT_STAGE %s kernel\n' "$mode"
MBT_MEASURE_GROUP=kernel python3 scripts/mbt_test_selection.py --job quint run --step "quint-connect MBT" -- cargo test --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support,blocking-api _mbt_test:: -- --ignored
printf 'MBT_STAGE %s testkit\n' "$mode"
MBT_MEASURE_GROUP=testkit python3 scripts/mbt_test_selection.py --job quint run --step "quint-connect MBT" -- cargo test -p fraktor-testkit --lib _mbt_test:: -- --ignored
printf 'MBT_STAGE %s actor-selection\n' "$mode"
MBT_MEASURE_GROUP=actor-selection python3 scripts/mbt_test_selection.py --job quint run --step "ActorSelection ask and resolve_one MBT" -- cargo test -p fraktor-actor --test actor_selection_ask_mbt -- --ignored
printf 'MBT_STAGE %s selection\n' "$mode"
MBT_MEASURE_GROUP=selection "$measure/measure" python3 scripts/mbt_test_selection.py --job quint check
"$measure/measure" snapshot selection-end
printf 'ran=true\n'
