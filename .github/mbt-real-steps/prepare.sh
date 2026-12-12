#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
root="$RUNNER_TEMP/mbt-real-steps"
mkdir -p "$root/evidence" "$root/bin" "$RUNNER_TEMP/mbt-test-lists"
cp -R .github/mbt-real-steps "$root/tools"
cp -R .github/quint-frontend "$root/tools/frontend"
chmod +x "$root/tools/measure"
ln -s "$root/tools/measure" "$root/bin/cargo"
ln -s "$root/tools/measure" "$root/bin/replay"

git checkout --detach "$MBT_SOURCE_SHA"
test "$(git rev-parse HEAD)" = "$MBT_SOURCE_SHA"
test "$RUNNER_ENVIRONMENT" = github-hosted
test "$(uname -m)" = x86_64
python3 -c 'import os; cpus=sorted(os.sched_getaffinity(0)); print("CPU affinity:", cpus); assert cpus==[0,1,2,3]'
{
    printf 'Measurement ref SHA: %s\nSource SHA: %s\n' "$GITHUB_SHA" "$MBT_SOURCE_SHA"
    printf 'Runner: %s %s %s\n' "$RUNNER_NAME" "$RUNNER_OS" "$RUNNER_ARCH"
    printf 'Arm: %s (%s %s)\n' "$MBT_TRIAL_ARM" "$MBT_TRIAL_CACHE" "$MBT_TRIAL_MODE"
    uname -srmo
    cat /etc/os-release /proc/sys/kernel/random/boot_id
    lscpu
    uptime
    rustc -Vv
    sha256sum "$root/tools/frontend/preload.cjs" "$root/tools/frontend/enable.sh"
} | tee "$root/evidence/runner.txt"
{
    printf 'MBT_ARM_EVIDENCE=%s/evidence\n' "$root"
    printf 'MBT_ARM_TOOLS=%s/tools\n' "$root"
    printf 'MBT_ARM_BIN=%s/bin\n' "$root"
    printf 'MBT_ARM_SOURCE=%s\n' "$GITHUB_WORKSPACE"
    printf 'MBT_MEASURE_REAL_CARGO=%s\n' "$(command -v cargo)"
    printf 'CARGO_INCREMENTAL=0\n'
    if [[ "$MBT_TRIAL_CACHE" == cold ]]; then
        mkdir "$root/cargo" "$root/npm" "$root/quint"
        printf 'CARGO_HOME=%s/cargo\n' "$root"
        printf 'npm_config_cache=%s/npm\n' "$root"
        printf 'QUINT_HOME=%s/quint\n' "$root"
    else
        printf 'QUINT_HOME=%s/.quint\n' "$HOME"
    fi
} >> "$GITHUB_ENV"
