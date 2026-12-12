#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
pair="$RUNNER_TEMP/mbt-same-host"
export MBT_PAIR_ROOT="$pair"
export MBT_PAIR_CPUS
MBT_PAIR_CPUS=$(cat "$pair/cpus")

result=0
for id in 01-regular 02-reuse 03-reuse 04-regular; do
    mode=${id#*-}
    evidence="$pair/evidence/$id"
    retained="$pair/completed-$id"
    test ! -e "$pair/current"
    mkdir "$pair/current" "$evidence"
    {
        printf 'active=%s\nretained=%s\n' "$pair/current" "$retained"
        stat -c 'initial_device_inode=%d:%i' "$pair/current"
    } > "$evidence/work-area.txt"
    printf 'MBT_ARM_BEGIN %s %s %s\n' "$id" "$mode" "$(date -u +%FT%TZ)" | tee -a "$pair/evidence/status.txt" "$evidence/status.txt"
    set +e
    GITHUB_STEP_SUMMARY="$evidence/selection.md" MBT_MEASURE_GROUP=trial \
        taskset --cpu-list "$MBT_PAIR_CPUS" "$pair/tools/measure" \
        timeout --signal=KILL 900s bash "$pair/tools/trial.sh" "$mode" \
        2>&1 | tee "$evidence/job.log"
    codes=("${PIPESTATUS[@]}")
    set -e
    code=${codes[0]}
    if (( codes[1] != 0 )); then
        code=${codes[1]}
    fi
    printf 'MBT_ARM_END %s %s %s %s\n' "$id" "$mode" "$code" "$(date -u +%FT%TZ)" | tee -a "$pair/evidence/status.txt" "$evidence/status.txt"
    if (( code != 0 )); then
        result=1
    fi
    if [[ -d "$pair/current/runner/mbt-measure" ]]; then
        (
            cd "$pair/current/runner/mbt-measure"
            find . -name '*.jsonl' -type f -exec cp --parents {} "$evidence" ';'
        )
    fi
    if [[ -d "$pair/current/runner/mbt-test-lists" ]]; then
        cp -R "$pair/current/runner/mbt-test-lists" "$evidence/selection-inputs"
    fi
    if [[ -f "$pair/current/measure.env" ]]; then
        cp "$pair/current/measure.env" "$evidence/"
    fi
    if [[ -d "$pair/current/frontend-cache" ]]; then
        find "$pair/current/frontend-cache" -maxdepth 1 -name '*.stage' -type f -printf '%s\n' > "$evidence/frontend-snapshot-sizes.txt"
    fi
    mv "$pair/current" "$retained"
    stat -c 'retained_device_inode=%d:%i' "$retained" >> "$evidence/work-area.txt"
    df -h "$pair" >> "$evidence/work-area.txt"
done
exit "$result"
