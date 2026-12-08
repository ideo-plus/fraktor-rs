#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Translate the ask lifecycle domain model (`fraktor-actor-kernel-domain::pattern`)
# to $OUT/AskPipeTimeout.lean with Charon and Aeneas (#1703).
set -eu
LEAN=$(cd "$(dirname "$0")/.." && pwd)
# This script runs inside a lean heavy-queue ticket (#1697, #1938).
"$LEAN/scripts/build.sh" in-ticket || exec "$LEAN/scripts/build.sh" run bash "$LEAN/AskPipeTimeout/extract.sh" "$@"
AENEAS_DIR=$(cd "${AENEAS_DIR:-$LEAN/.aeneas}" && pwd)
OUT=${OUT:-$LEAN/AskPipeTimeout/.extract}
rm -rf "$OUT" && mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
unset CARGO_TARGET_DIR
START_FROM="crate::pattern::ask_lifecycle::AskLifecycle::new,crate::pattern::ask_lifecycle::AskLifecycle::settled,crate::pattern::ask_lifecycle::AskLifecycle::outcome,crate::pattern::ask_lifecycle::AskLifecycle::is_completed,crate::pattern::ask_lifecycle::AskLifecycle::is_system_terminated,crate::pattern::ask_lifecycle::AskLifecycle::can_expire,crate::pattern::ask_lifecycle::AskLifecycle::pipe,crate::pattern::ask_lifecycle::AskLifecycle::reply,crate::pattern::ask_lifecycle::AskLifecycle::expire,crate::pattern::ask_lifecycle::AskLifecycle::terminate_system"
cd "$LEAN/../../crates/fraktor-actor-kernel-domain"
"$AENEAS_DIR/charon" cargo --preset=aeneas --start-from="$START_FROM" \
  --rustc-arg=--cap-lints=warn --dest-file "$OUT/AskPipeTimeout.llbc" -- --lib \
  > "$OUT/charon.log" 2>&1 || { cat "$OUT/charon.log"; exit 1; }
"$AENEAS_DIR/aeneas" -backend lean -no-progress-bar -loops-to-rec -dest "$OUT" "$OUT/AskPipeTimeout.llbc" \
  > "$OUT/aeneas.log" 2>&1 || { cat "$OUT/aeneas.log"; exit 1; }
ls "$OUT"
