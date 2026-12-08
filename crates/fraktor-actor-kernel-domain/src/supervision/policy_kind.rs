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

//! The built-in decision policy of a supervisor strategy.

use crate::supervision::{FailureKind, SupervisionDirective};

/// The pure decision rule of a built-in `SupervisorStrategy` policy.
///
/// Mirrors `SupervisorStrategy::decide` without closures or time windows.
#[derive(Clone, Copy)]
pub enum PolicyKind {
  /// `SupervisorStrategy::default_strategy`.
  RestartAlways,
  /// `SupervisorStrategy::stopping_strategy`.
  StopAlways,
  /// `OneForOneStrategy` with an optional flag to restart initialization failures.
  OneForOne {
    /// Whether an initialization failure requests a restart instead of a stop.
    restart_initialization_failures: bool,
  },
  /// `AllForOneStrategy`.
  AllForOne,
}

impl PolicyKind {
  /// Decides the directive for `failure` under this built-in policy.
  pub const fn decide(self, failure: FailureKind) -> SupervisionDirective {
    match self {
      | Self::RestartAlways => failure.default_directive(),
      | Self::StopAlways => match failure {
        | FailureKind::NonException => SupervisionDirective::Escalate,
        | FailureKind::Initialization
        | FailureKind::Killed
        | FailureKind::DeathPact
        | FailureKind::MessageHandling
        | FailureKind::PostRestart => SupervisionDirective::Stop,
      },
      | Self::AllForOne => match failure {
        | FailureKind::PostRestart => SupervisionDirective::Stop,
        | FailureKind::NonException => SupervisionDirective::Escalate,
        | FailureKind::Initialization | FailureKind::Killed | FailureKind::DeathPact | FailureKind::MessageHandling => {
          SupervisionDirective::Restart
        },
      },
      | Self::OneForOne { restart_initialization_failures } => match failure {
        | FailureKind::PostRestart => SupervisionDirective::Stop,
        | FailureKind::Initialization => {
          if restart_initialization_failures {
            SupervisionDirective::Restart
          } else {
            SupervisionDirective::Stop
          }
        },
        | FailureKind::Killed | FailureKind::DeathPact | FailureKind::MessageHandling | FailureKind::NonException => {
          SupervisionDirective::Restart
        },
      },
    }
  }
}
