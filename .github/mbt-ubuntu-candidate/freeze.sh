#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
root="$RUNNER_TEMP/mbt-ubuntu-candidate"
test "$(git rev-parse HEAD)" = "$MBT_SOURCE_SHA"
test "$RUNNER_ENVIRONMENT" = github-hosted
test "$(uname -m)" = x86_64
{
    printf 'Measurement ref SHA: %s\nSource SHA: %s\n' "$GITHUB_SHA" "$MBT_SOURCE_SHA"
    printf 'Runner: %s %s %s\nCache condition: %s\n' "$RUNNER_NAME" "$RUNNER_OS" "$RUNNER_ARCH" "$MBT_CACHE_CONDITION"
    printf 'Restore hits rust=%s npm=%s evaluator=%s\n' "$MBT_RUST_HIT" "$MBT_NPM_HIT" "$MBT_EVALUATOR_HIT"
    uname -srmo
    cat /etc/os-release /proc/sys/kernel/random/boot_id
    lscpu
    uptime
    rustc -Vv
    node --version
    npm --version
    sha256sum "$(command -v node)" "$root/tools/frontend/preload.cjs"
    df -h "$root"
} | tee "$root/evidence/runner.txt"

python3 - <<'PY' > "$root/cpus"
import os
cpus = sorted(os.sched_getaffinity(0))
assert len(cpus) == 4, cpus
print(",".join(map(str, cpus)))
PY
cp "$root/cpus" "$root/evidence/cpus.txt"

pack() {
    local base=$1 archive=$2
    shift 2
    local names=()
    if [[ "$MBT_CACHE_CONDITION" == restored ]]; then
        for name in "$@"; do
            if [[ -e "$base/$name" ]]; then names+=("$name"); fi
        done
    fi
    if ((${#names[@]})); then
        tar -C "$base" -cf "$root/$archive" -- "${names[@]}"
    else
        tar -cf "$root/$archive" --files-from /dev/null
    fi
    printf '%s paths: %s\n' "$archive" "${names[*]}"
}
{
    pack "${CARGO_HOME:-$HOME/.cargo}" cargo.tar registry git
    pack "$(npm config get cache)" npm.tar _cacache
    pack "$HOME/.quint" evaluator.tar rust-evaluator-v0.8.0
    pack "$GITHUB_WORKSPACE" target.tar target tools/kernel-source-tests/target
    (
        cd "$root"
        sha256sum cargo.tar npm.tar evaluator.tar target.tar | tee seeds.sha256
        stat -c '%n %s bytes' cargo.tar npm.tar evaluator.tar target.tar
    )
} | tee "$root/evidence/rust-and-dependency-snapshot.txt"
date -u +%s.%N | tee "$root/evidence/shared-preparation-end.epoch"
