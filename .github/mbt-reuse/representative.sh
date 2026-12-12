#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
pair="$FRAKTOR_FRONTEND_ROOT"
phase="$RUNNER_TEMP/mbt-measure/phase"
evidence="$pair/evidence"

if [[ "$1" == build ]]; then
    evaluator="$QUINT_HOME/rust-evaluator-v0.8.0/quint_evaluator"
    {
        printf 'Workflow SHA: %s\nSource SHA: %s\n' "$GITHUB_SHA" "$(git rev-parse HEAD)"
        printf 'Runner: %s\n' "$RUNNER_NAME"
        cat /proc/sys/kernel/random/boot_id
        uname -srmo
        cat /etc/os-release
        lscpu
        uptime
        taskset -pc "$$"
        rustc -Vv
        test "$(node --version)" = v22.23.5
        test "$(node -p "require('@informalsystems/quint/package.json').version")" = 0.35.0
        sha256sum "$(command -v node)" "$evaluator" package-lock.json
        printf '2f822d544601dfff107f57d945b649d15c5bf6302595735a6bd9cdc7ee9669bd  %s\n' "$(command -v node)" | sha256sum -c -
        printf 'e9ddf0b63e9275b8684fb5b3a12f1f3e960851610260853ece9ffdea6c0857c0  %s\n' "$evaluator" | sha256sum -c -
    } | tee "$evidence/runner.txt"

    FRAKTOR_MBT_CACHE_MODE=off GITHUB_ENV="$pair/phase.env" bash "$phase/setup.sh"
    python3 "$pair/harness/capture-itf.py" "$phase/node.cjs"
    while IFS='=' read -r key value; do
        export "$key=$value"
    done < "$pair/phase.env"

    /usr/bin/time -v -o "$evidence/build-time.txt" \
        cargo test --locked --manifest-path tools/kernel-source-tests/Cargo.toml \
        --lib --no-default-features --features test-support,blocking-api --no-run --message-format=json \
        > "$evidence/build.jsonl"
    python3 - "$evidence/build.jsonl" > "$pair/binary" <<'PY'
import json
import sys
with open(sys.argv[1]) as stream:
    binary, = (row["executable"] for line in stream if (row := json.loads(line)).get("reason") == "compiler-artifact"
               and row.get("executable") and row["profile"]["test"])
print(binary)
PY
    sha256sum "$(cat "$pair/binary")" | tee "$evidence/rust-replay-binary.sha256"
    exit 0
fi

test "$1" = run
while IFS='=' read -r key value; do
    export "$key=$value"
done < "$pair/phase.env"
export PATH="$phase/bin:$PWD/node_modules/.bin:$PATH"
export FRAKTOR_FRONTEND_BUILD
FRAKTOR_FRONTEND_BUILD="$(sha256sum package-lock.json "$pair/harness/frontend.cjs")"
cd tools/kernel-source-tests
python3 "$pair/harness/exercise.py" "$(cat "$pair/binary")" "$evidence"
python3 "$pair/harness/compare.py" "$evidence"
