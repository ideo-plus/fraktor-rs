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

//! The judgments a parent makes about a child that fails.

mod all_for_one_scope;
mod escalated_cause_origin;
mod failure_kind;
mod failure_log_action;
mod inline_panic_action;
mod policy_kind;
mod restart_history;
mod restart_hook_plan;
mod resume_action;
mod retry_limit;
mod strategy_profile;
mod strategy_selection;
mod strategy_source;
mod supervision_directive;

pub use all_for_one_scope::AllForOneScope;
pub use escalated_cause_origin::EscalatedCauseOrigin;
pub use failure_kind::FailureKind;
pub use failure_log_action::FailureLogAction;
pub use inline_panic_action::InlinePanicAction;
pub use policy_kind::PolicyKind;
pub use restart_history::RestartHistory;
pub use restart_hook_plan::RestartHookPlan;
pub use resume_action::ResumeAction;
pub use retry_limit::RetryLimit;
pub use strategy_profile::StrategyProfile;
pub use strategy_selection::StrategySelection;
pub use strategy_source::StrategySource;
pub use supervision_directive::SupervisionDirective;
