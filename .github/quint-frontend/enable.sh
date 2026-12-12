#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

preload="$(cd "$(dirname "$0")" && pwd)/preload.cjs"
if ! cache=$(mktemp -d "$RUNNER_TEMP/quint-frontend.XXXXXXXX"); then
    exit 0
fi
cli=$(realpath node_modules/.bin/quint)
lock=$(sha256sum package-lock.json)
{
    printf 'FRAKTOR_QUINT_FRONTEND_DIR=%s\n' "$cache"
    printf 'FRAKTOR_QUINT_FRONTEND_CLI=%s\n' "$cli"
    printf 'FRAKTOR_QUINT_FRONTEND_LOCK=%s\n' "${lock%% *}"
    printf 'NODE_OPTIONS=%s%s--require="%s"\n' "${NODE_OPTIONS:-}" "${NODE_OPTIONS:+ }" "$preload"
} >> "$GITHUB_ENV"
