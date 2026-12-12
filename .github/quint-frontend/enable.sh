#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

if [[ -z "${RUNNER_TEMP:-}" || -z "${GITHUB_ENV:-}" || -z "${GITHUB_OUTPUT:-}" ]] ||
    ! preload="$(cd "$(dirname "$0")" && pwd)/preload.cjs" ||
    ! cache=$(mktemp -d "$RUNNER_TEMP/quint-frontend.XXXXXXXX") ||
    ! cli=$(realpath node_modules/.bin/quint) ||
    ! lock=$(sha256sum package-lock.json); then
    printf '%s\n' 'Quint frontend cache preparation failed. The MBT will use normal analysis.' >&2
    exit 0
fi

if ! printf 'FRAKTOR_QUINT_FRONTEND_DIR=%s\nFRAKTOR_QUINT_FRONTEND_CLI=%s\nFRAKTOR_QUINT_FRONTEND_LOCK=%s\n' \
        "$cache" "$cli" "${lock%% *}" >> "$GITHUB_ENV" ||
    ! printf 'preload=%s\n' "$preload" >> "$GITHUB_OUTPUT"; then
    printf '%s\n' 'Quint frontend cache environment is unavailable. The MBT will use normal analysis.' >&2
fi
