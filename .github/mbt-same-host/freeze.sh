#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
pair="$RUNNER_TEMP/mbt-same-host"
test "$(git rev-parse HEAD)" = "$MBT_SOURCE_SHA"
test "$(uname -m)" = x86_64
test "$(node --version)" = v22.23.5
printf '2f822d544601dfff107f57d945b649d15c5bf6302595735a6bd9cdc7ee9669bd  %s\n' "$(command -v node)" | sha256sum -c -

{
    printf 'Measurement runner: %s %s %s, %s available CPUs\n' "$RUNNER_NAME" "$RUNNER_OS" "$RUNNER_ARCH" "$(nproc)"
    uname -srmo
    cat /etc/os-release
    cat /proc/sys/kernel/random/boot_id
    lscpu | awk -F: '$1 ~ /^(Architecture|CPU\(s\)|Model name|Hypervisor vendor)$/'
    rustc -Vv
    node -p 'JSON.stringify({version:process.version, cpus:require("node:os").cpus().length, parallelism:require("node:os").availableParallelism()})'
    rustup which cargo
    sha256sum "$(command -v node)" "$(rustup which rustc)" "$(rustup which cargo)"
    uptime
    df -h "$pair"
} | tee "$pair/evidence/runner.txt"

python3 - <<'PY' > "$pair/cpus"
import os

cpus = sorted(os.sched_getaffinity(0))
assert len(cpus) == 4, cpus
print(",".join(map(str, cpus)))
PY
cat "$pair/cpus" | tee "$pair/evidence/cpus.txt"

pack() {
    local base=$1 archive=$2
    shift 2
    local names=()
    for name in "$@"; do
        if [[ -e "$base/$name" ]]; then
            names+=("$name")
        fi
    done
    if ((${#names[@]})); then
        tar -C "$base" -cf "$archive" -- "${names[@]}"
    else
        tar -cf "$archive" --files-from /dev/null
    fi
    printf '%s initial paths: %s\n' "$(basename "$archive")" "${names[*]}"
}

pack "${CARGO_HOME:-$HOME/.cargo}" "$pair/cargo.tar" registry git
pack "$GITHUB_WORKSPACE" "$pair/target.tar" target tools/kernel-source-tests/target
(
    cd "$pair"
    sha256sum cargo.tar target.tar | tee seeds.sha256
    stat -c '%n %s bytes' cargo.tar target.tar
) | tee "$pair/evidence/rust-snapshot.txt"
