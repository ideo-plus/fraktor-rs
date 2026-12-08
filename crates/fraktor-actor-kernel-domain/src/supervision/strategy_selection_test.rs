// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use crate::supervision::{
  AllForOneScope, EscalatedCauseOrigin, FailureKind, FailureLogAction, InlinePanicAction, PolicyKind, RestartHookPlan,
  ResumeAction, StrategyProfile, StrategySelection, StrategySource, SupervisionDirective,
};

#[test]
fn default_directive_stops_death_pact_and_post_restart() {
  assert!(matches!(FailureKind::DeathPact.default_directive(), SupervisionDirective::Stop));
  assert!(matches!(FailureKind::PostRestart.default_directive(), SupervisionDirective::Stop));
  assert!(matches!(FailureKind::Initialization.default_directive(), SupervisionDirective::Stop));
  assert!(matches!(FailureKind::Killed.default_directive(), SupervisionDirective::Stop));
  assert!(matches!(FailureKind::MessageHandling.default_directive(), SupervisionDirective::Restart));
  assert!(matches!(FailureKind::NonException.default_directive(), SupervisionDirective::Escalate));
}

#[test]
fn escalate_never_logs_and_keeps_child_cause() {
  assert!(matches!(SupervisionDirective::Escalate.log_action(true), FailureLogAction::None));
  assert!(matches!(SupervisionDirective::Resume.log_action(true), FailureLogAction::Warning));
  assert!(matches!(SupervisionDirective::Restart.log_action(true), FailureLogAction::Error));
  assert!(matches!(SupervisionDirective::Stop.log_action(true), FailureLogAction::Error));
  assert!(matches!(SupervisionDirective::Restart.log_action(false), FailureLogAction::None));
  assert!(matches!(
    EscalatedCauseOrigin::for_outcome(Some(SupervisionDirective::Escalate)),
    EscalatedCauseOrigin::ChildOriginal
  ));
  assert!(matches!(EscalatedCauseOrigin::for_outcome(None), EscalatedCauseOrigin::DeciderPanic));
}

#[test]
fn post_restart_ignores_spawn_strategy_and_pool_routees_use_governing() {
  let gov = StrategyProfile::new(false, true);
  let spawn = StrategyProfile::new(true, true);
  let sel = StrategySelection::select(FailureKind::PostRestart, Some(gov), Some(spawn), false, true);
  assert!(matches!(sel.source, StrategySource::Governing));
  assert!(matches!(sel.all_for_one, AllForOneScope::None));
  assert!(sel.invoke_decider);

  let pool_sel = StrategySelection::select(FailureKind::MessageHandling, Some(gov), None, false, true);
  assert!(matches!(pool_sel.source, StrategySource::Governing));
  assert!(pool_sel.invoke_decider);
}

#[test]
fn resume_inline_panic_and_restart_hooks_follow_contract() {
  assert!(matches!(ResumeAction::decide(false, false, false), ResumeAction::Create));
  assert!(matches!(ResumeAction::decide(true, true, true), ResumeAction::Recreate));
  assert!(matches!(ResumeAction::decide(true, true, false), ResumeAction::Unsuspend));
  assert!(matches!(ResumeAction::decide(true, false, true), ResumeAction::Unsuspend));

  assert!(matches!(InlinePanicAction::decide(true), InlinePanicAction::ResumeWithChildCause));
  assert!(matches!(InlinePanicAction::decide(false), InlinePanicAction::LeaveSuspended));

  let failed = RestartHookPlan::evaluate(false, false);
  assert!(
    failed.run_pre_restart && failed.next_fatal && failed.report_post_restart_failure && failed.wraps_original_cause
  );
  let recovered = RestartHookPlan::evaluate(true, true);
  assert!(!recovered.run_pre_restart && recovered.next_fatal && !recovered.report_post_restart_failure);

  assert!(matches!(
    PolicyKind::OneForOne { restart_initialization_failures: false }.decide(FailureKind::PostRestart),
    SupervisionDirective::Stop
  ));
  assert!(matches!(PolicyKind::AllForOne.decide(FailureKind::NonException), SupervisionDirective::Escalate));
}
