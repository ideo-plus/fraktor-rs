#!/bin/bash
# Translate the judge crate (../judge) to SynCheck/ReplacedDrop.lean with Charon and Aeneas.
# The tools come from the Aeneas pilot: AENEAS_DIR defaults to ~/lean-pilot-20261206/tools/aeneas.
set -eu
LEAN=$(cd "$(dirname "$0")" && pwd)
JUDGE=$LEAN/../../syn-check/judge
export PATH=${AENEAS_DIR:-$HOME/lean-pilot-20261206/tools/aeneas}:$PATH
unset CARGO_TARGET_DIR
OUT=${OUT:-$LEAN/.extract}
rm -rf "$OUT" && mkdir -p "$OUT"
cd "$JUDGE"
charon cargo --preset aeneas --dest-file "$OUT/judge.llbc" -- --lib > "$OUT/charon.log" 2>&1 || { cat "$OUT/charon.log"; exit 1; }
aeneas -backend lean -all-computable -dest "$OUT" "$OUT/judge.llbc" > "$OUT/aeneas.log" 2>&1 || { cat "$OUT/aeneas.log"; exit 1; }
ls "$OUT"
