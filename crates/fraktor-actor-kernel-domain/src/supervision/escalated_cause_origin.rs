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

//! Which failure cause propagates upward when a supervisor decides or panics.

use crate::supervision::SupervisionDirective;

/// Identifies which cause propagates to the parent's own supervisor after a
/// supervision decision (`escalate_supervision.qnt`, `failure_cause.qnt`).
#[derive(Clone, Copy)]
pub enum EscalatedCauseOrigin {
  /// The directive was handled locally; nothing escalates upward.
  HandledLocally,
  /// `Directive::Escalate`: the parent fails with the child's original cause
  /// unwrapped (`dungeon/FaultHandling.scala:305-317`).
  ChildOriginal,
  /// The decider panicked: the parent fails with the decider's own panic cause.
  DeciderPanic,
}

impl EscalatedCauseOrigin {
  /// Returns which cause propagates upward for a decision outcome (`None`
  /// represents a decider panic).
  pub const fn for_outcome(directive: Option<SupervisionDirective>) -> Self {
    match directive {
      | None => Self::DeciderPanic,
      | Some(SupervisionDirective::Escalate) => Self::ChildOriginal,
      | Some(SupervisionDirective::Resume | SupervisionDirective::Restart | SupervisionDirective::Stop) => {
        Self::HandledLocally
      },
    }
  }
}
