#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
if [[ "$MBT_TRIAL_CACHE" == cold ]]; then
    npm_cache="$npm_config_cache"
else
    npm_cache=$(npm config get cache)
fi
{
    printf 'Mode: %s\n' "$MBT_TRIAL_CACHE"
    printf 'Cache hits: rust=%s npm=%s evaluator=%s\n' "$MBT_RUST_HIT" "$MBT_NPM_HIT" "$MBT_EVALUATOR_HIT"
    printf 'Effective cargo profile: incremental=%s test-debug=%s\n' "$CARGO_INCREMENTAL" "${CARGO_PROFILE_TEST_DEBUG:-default}"
    for candidate in "${CARGO_HOME:-$HOME/.cargo}/registry" "${CARGO_HOME:-$HOME/.cargo}/git" \
        "$PWD/target" "$PWD/tools/kernel-source-tests/target" \
        "$npm_cache/_cacache" "$QUINT_HOME/rust-evaluator-v0.8.0"; do
        if [[ -e "$candidate" ]]; then du -sb "$candidate"; else printf 'absent %s\n' "$candidate"; fi
        if [[ "$MBT_TRIAL_CACHE" == cold ]]; then test ! -e "$candidate"; fi
    done
    if [[ "$MBT_TRIAL_CACHE" == cold ]]; then
        test -z "$(ls -A "$CARGO_HOME")"
        test -z "$(ls -A "$npm_config_cache")"
        test -z "$(ls -A "$QUINT_HOME")"
    fi
    node --version
    sha256sum "$(command -v node)"
} | tee "$MBT_ARM_EVIDENCE/cache-state.txt"
