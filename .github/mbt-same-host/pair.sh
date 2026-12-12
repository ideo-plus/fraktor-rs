#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
pair="$RUNNER_TEMP/mbt-same-host"
export MBT_PAIR_ROOT="$pair"
export MBT_PAIR_CPUS
MBT_PAIR_CPUS=$(cat "$pair/cpus")

case "$MBT_PAIR_ORDER" in
    off-on) trials=(off on) ;;
    on-off) trials=(on off) ;;
    *) exit 2 ;;
esac

result=0
for mode in "${trials[@]}"; do
    test ! -e "$pair/current"
    mkdir "$pair/current"
    printf 'MBT_ARM_BEGIN %s %s\n' "$mode" "$(date -u +%FT%TZ)" | tee -a "$pair/evidence/status.txt"
    set +e
    MBT_MEASURE_GROUP=trial taskset --cpu-list "$MBT_PAIR_CPUS" "$pair/tools/measure" \
        timeout --signal=KILL 900s bash "$pair/tools/trial.sh" "$mode" \
        2>&1 | tee "$pair/evidence/$mode.log"
    codes=("${PIPESTATUS[@]}")
    set -e
    code=${codes[0]}
    if (( codes[1] != 0 )); then
        code=${codes[1]}
    fi
    printf 'MBT_ARM_END %s %s %s\n' "$mode" "$code" "$(date -u +%FT%TZ)" | tee -a "$pair/evidence/status.txt"
    if (( code != 0 )); then
        result=1
    fi
    if [[ -d "$pair/current/runner/mbt-measure" ]]; then
        mkdir -p "$pair/evidence/$mode"
        (
            cd "$pair/current/runner/mbt-measure"
            find . -name '*.jsonl' -type f -exec cp --parents {} "$pair/evidence/$mode" ';'
        )
    fi
    mv "$pair/current" "$pair/completed-$mode"
done
exit "$result"
