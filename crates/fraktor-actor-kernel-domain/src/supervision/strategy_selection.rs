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

//! The pure strategy selection judgment of `Executor::choose_decision`.

use crate::supervision::{AllForOneScope, FailureKind, StrategyProfile, StrategySource};

#[cfg(test)]
#[path = "strategy_selection_test.rs"]
mod tests;

/// The strategy selected for one failure, whether its decider closure should
/// run, and the all-for-one scope to apply.
#[derive(Clone, Copy)]
pub struct StrategySelection {
  /// Which candidate strategy handles the failure.
  pub source: StrategySource,
  /// Whether to run the strategy's decider under the panic catcher (`true`)
  /// or evaluate its built-in policy directly (`false`).
  pub invoke_decider: bool,
  /// Where an all-for-one reach came from, if any.
  pub all_for_one: AllForOneScope,
}

impl StrategySelection {
  /// Selects the deciding strategy for a failure, mirroring
  /// `Executor::choose_decision`.
  ///
  /// A `PostRestart` failure always ignores `spawn_strategy` so the parent's
  /// governing strategy decides. Pool routees have no `spawn_strategy` and
  /// therefore always delegate to their router head's `governing` strategy.
  pub const fn select(
    kind: FailureKind,
    governing: Option<StrategyProfile>,
    spawn_strategy: Option<StrategyProfile>,
    escalation: bool,
    parent_not_top: bool,
  ) -> Self {
    let effective_spawn = match kind {
      | FailureKind::PostRestart => None,
      | FailureKind::Initialization
      | FailureKind::Killed
      | FailureKind::DeathPact
      | FailureKind::MessageHandling
      | FailureKind::NonException => spawn_strategy,
    };
    if parent_not_top {
      if let Some(spawn) = effective_spawn {
        let all_for_one = if spawn.is_all_for_one { AllForOneScope::Spawned } else { AllForOneScope::None };
        return Self { source: StrategySource::Spawned, invoke_decider: true, all_for_one };
      }
    }
    if let Some(gov) = governing {
      if gov.is_all_for_one {
        return Self {
          source: StrategySource::Governing,
          invoke_decider: true,
          all_for_one: AllForOneScope::Governing,
        };
      }
    }
    if let Some(spawn) = effective_spawn {
      if spawn.is_all_for_one {
        return Self { source: StrategySource::Spawned, invoke_decider: true, all_for_one: AllForOneScope::Spawned };
      }
    }
    if let Some(gov) = governing {
      if gov.has_custom_decider {
        return Self { source: StrategySource::Governing, invoke_decider: true, all_for_one: AllForOneScope::None };
      }
    }
    if let Some(spawn) = effective_spawn {
      let speaks = escalation || matches!(kind, FailureKind::Initialization);
      if spawn.has_custom_decider && speaks {
        return Self { source: StrategySource::Spawned, invoke_decider: true, all_for_one: AllForOneScope::None };
      }
    }
    match effective_spawn {
      | Some(_) => Self { source: StrategySource::Spawned, invoke_decider: false, all_for_one: AllForOneScope::None },
      | None => match governing {
        | Some(_) => {
          Self { source: StrategySource::Governing, invoke_decider: false, all_for_one: AllForOneScope::None }
        },
        | None => Self { source: StrategySource::Default, invoke_decider: false, all_for_one: AllForOneScope::None },
      },
    }
  }
}
