#!/bin/bash
# Translate the judge crate (tools/syn-check/judge) to .extract/Judge.lean with Charon and Aeneas.
# The tools come from tools/lean/.aeneas (the Aeneas release, as in lean-verify.yml), or from AENEAS_DIR.
set -eu
LEAN=$(cd "$(dirname "$0")" && pwd)
JUDGE=$LEAN/../../syn-check/judge
AENEAS_DIR=${AENEAS_DIR:-$LEAN/../.aeneas}
export PATH=$AENEAS_DIR:$PATH
unset CARGO_TARGET_DIR
OUT=${OUT:-$LEAN/.extract}
rm -rf "$OUT" && mkdir -p "$OUT"
cd "$JUDGE"
charon cargo --preset aeneas --dest-file "$OUT/judge.llbc" -- --lib > "$OUT/charon.log" 2>&1 || { cat "$OUT/charon.log"; exit 1; }
aeneas -backend lean -all-computable -loops-to-rec -dest "$OUT" "$OUT/judge.llbc" > "$OUT/aeneas.log" 2>&1 || { cat "$OUT/aeneas.log"; exit 1; }
ls "$OUT"
