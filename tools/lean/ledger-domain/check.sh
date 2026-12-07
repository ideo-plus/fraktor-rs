#!/usr/bin/env bash
# Builds the ledger-domain proofs and fails on `sorry` or on an axiom beyond
# Lean's standard three. Run it through heavy-queue: it runs lake build.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
log="$(mktemp)"
trap 'rm -f "$log"' EXIT
cd "$here/.."
lake build LedgerDomain 2>&1 | tee "$log" | tail -1
if grep -n "declaration uses .sorry." "$log"; then exit 1; fi
axioms="$(lake env lean ledger-domain/LedgerDomain/Axioms.lean)"
echo "$axioms"
if echo "$axioms" | grep -v "depends on axioms: \[propext, Classical.choice, Quot.sound\]$" | grep -q .; then
  echo "a theorem depends on another axiom" >&2
  exit 1
fi
