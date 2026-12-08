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

//! The pure supervision directive and its logging judgment.

use crate::supervision::FailureLogAction;

/// The directive a supervisor chooses for a failed child.
///
/// Mirrors `org.apache.pekko.actor.SupervisorStrategy.Directive`.
#[derive(Clone, Copy)]
pub enum SupervisionDirective {
  /// Resume message processing without recreating the child.
  Resume,
  /// Recreate the child and run its restart hooks.
  Restart,
  /// Stop the child permanently.
  Stop,
  /// Escalate the child's failure to the deciding parent's own supervisor.
  Escalate,
}

impl SupervisionDirective {
  /// Returns whether this directive is handled locally by the deciding parent.
  pub const fn is_local(self) -> bool {
    match self {
      | Self::Escalate => false,
      | Self::Resume | Self::Restart | Self::Stop => true,
    }
  }

  /// Returns the log event level published for this directive.
  ///
  /// Mirrors `SupervisorStrategy.handleFailure` and `logFailure`
  /// (`actor/FaultHandling.scala:365-422`): `Escalate` never publishes an
  /// event even when `logging_enabled` is true.
  pub const fn log_action(self, logging_enabled: bool) -> FailureLogAction {
    match self {
      | Self::Escalate => FailureLogAction::None,
      | Self::Resume => {
        if logging_enabled {
          FailureLogAction::Warning
        } else {
          FailureLogAction::None
        }
      },
      | Self::Restart | Self::Stop => {
        if logging_enabled {
          FailureLogAction::Error
        } else {
          FailureLogAction::None
        }
      },
    }
  }
}
