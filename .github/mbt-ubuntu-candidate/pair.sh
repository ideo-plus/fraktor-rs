#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
root="$RUNNER_TEMP/mbt-ubuntu-candidate"
export MBT_PAIR_ROOT="$root"
cpus=$(cat "$root/cpus")
export MBT_PAIR_AFFINITY
MBT_PAIR_AFFINITY=$(taskset --cpu-list "$cpus" bash -c 'taskset -pc "$$"' | awk '{ print $NF }')
status=0
for arm in 01-regular 02-reuse 03-reuse 04-regular; do
    mode="${arm#*-}"
    export MBT_ARM_EVIDENCE="$root/evidence/$arm"
    mkdir "$root/current" "$MBT_ARM_EVIDENCE"
    stat -c '%d:%i' "$root/current" > "$MBT_ARM_EVIDENCE/initial-inode.txt"
    printf 'MBT_ARM_BEGIN %s %s\n' "$arm" "$(date -u +%FT%TZ)" | tee -a "$root/evidence/status.txt"
    set +e
    MBT_MEASURE_GROUP=trial taskset --cpu-list "$cpus" "$root/tools/measure" \
        timeout --signal=KILL 900s bash "$root/tools/trial.sh" "$mode" \
        2>&1 | tee "$MBT_ARM_EVIDENCE/job.log"
    codes=("${PIPESTATUS[@]}")
    set -e
    code="${codes[0]}"
    if (( codes[1] != 0 )); then code="${codes[1]}"; fi
    printf 'MBT_ARM_END %s %s %s\n' "$arm" "$code" "$(date -u +%FT%TZ)" | tee -a "$root/evidence/status.txt"
    if (( code != 0 )); then status=1; fi
    if [[ -f "$root/current/frontend.env" ]]; then
        cache=$(sed -n 's/^FRAKTOR_QUINT_FRONTEND_DIR=//p' "$root/current/frontend.env")
        if [[ -n "$cache" && -d "$cache" ]]; then
            find "$cache" -name '*.stage' -type f -printf '%s\n' > "$MBT_ARM_EVIDENCE/frontend-sizes.txt"
        fi
    fi
    rm -rf -- "$root/current"
    df -h "$root"
done
exit "$status"
