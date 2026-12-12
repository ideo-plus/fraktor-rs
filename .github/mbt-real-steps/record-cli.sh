#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
npm --version
cli=$(realpath node_modules/.bin/quint)
test "$(node -p 'require("@informalsystems/quint/package.json").version')" = 0.35.0
printf 'MBT_CLI_REAL=%s\n' "$cli" >> "$GITHUB_ENV"
node -p 'require("@informalsystems/quint/package.json").version' | tee "$MBT_ARM_EVIDENCE/quint-version.txt"
sha256sum "$cli" "$QUINT_HOME/rust-evaluator-v0.8.0/quint_evaluator" | tee "$MBT_ARM_EVIDENCE/binaries.sha256"
