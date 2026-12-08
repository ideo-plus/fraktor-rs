#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Translate the pure supervision decision judgments of fraktor-actor-kernel-domain (--lib)
# to $OUT/SupervisionDecision.lean with Charon and Aeneas, as lean-verify.yml does (#1702).
set -eu
LEAN=$(cd "$(dirname "$0")/.." && pwd)
# This script runs inside a lean heavy-queue ticket (#1697, #1938).
"$LEAN/scripts/build.sh" in-ticket || exec "$LEAN/scripts/build.sh" run bash "$LEAN/SupervisionDecision/extract.sh" "$@"
AENEAS_DIR=$(cd "${AENEAS_DIR:-$LEAN/.aeneas}" && pwd)
OUT=${OUT:-$LEAN/SupervisionDecision/.extract}
rm -rf "$OUT" && mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
unset CARGO_TARGET_DIR
START_FROM="crate::supervision::failure_kind::FailureKind::default_directive"
START_FROM="$START_FROM,crate::supervision::supervision_directive::SupervisionDirective::is_local"
START_FROM="$START_FROM,crate::supervision::supervision_directive::SupervisionDirective::log_action"
START_FROM="$START_FROM,crate::supervision::policy_kind::PolicyKind::decide"
START_FROM="$START_FROM,crate::supervision::strategy_profile::StrategyProfile::new"
START_FROM="$START_FROM,crate::supervision::strategy_selection::StrategySelection::select"
START_FROM="$START_FROM,crate::supervision::resume_action::ResumeAction::decide"
START_FROM="$START_FROM,crate::supervision::inline_panic_action::InlinePanicAction::decide"
START_FROM="$START_FROM,crate::supervision::escalated_cause_origin::EscalatedCauseOrigin::for_outcome"
START_FROM="$START_FROM,crate::supervision::restart_hook_plan::RestartHookPlan::should_run_pre_restart"
START_FROM="$START_FROM,crate::supervision::restart_hook_plan::RestartHookPlan::evaluate"
cd "$LEAN/../../crates/fraktor-actor-kernel-domain"
"$AENEAS_DIR/charon" cargo --preset=aeneas \
  "--start-from=$START_FROM" \
  --rustc-arg=--cap-lints=warn --dest-file "$OUT/SupervisionDecision.llbc" -- --lib \
  > "$OUT/charon.log" 2>&1 || { cat "$OUT/charon.log"; exit 1; }
"$AENEAS_DIR/aeneas" -backend lean -no-progress-bar -loops-to-rec -dest "$OUT" "$OUT/SupervisionDecision.llbc" \
  > "$OUT/aeneas.log" 2>&1 || { cat "$OUT/aeneas.log"; exit 1; }
ls "$OUT"
