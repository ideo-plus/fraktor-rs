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

//! The kind of failure a child raised and its default supervision directive.

use crate::supervision::SupervisionDirective;

/// The kind of failure a child raised, as `SupervisorStrategy.defaultDecider`
/// classifies it (`actor/FaultHandling.scala:218-232`).
#[derive(Clone, Copy)]
pub enum FailureKind {
  /// Startup or `preStart` failure (`ActorInitializationException`).
  Initialization,
  /// Explicit `Kill` failure (`ActorKilledException`).
  Killed,
  /// Unhandled `Terminated` failure (`DeathPactException`).
  DeathPact,
  /// Ordinary message-handling failure (`Exception`).
  MessageHandling,
  /// Failed recreation or `postRestart` (`PostRestartException`).
  PostRestart,
  /// Non-exception failure (`java.lang.Error` / assertion failure).
  NonException,
}

impl FailureKind {
  /// Maps a failure kind to the directive of Pekko's `defaultDecider`.
  ///
  /// Stops on `Initialization`, `Killed`, `DeathPact`, and `PostRestart`,
  /// restarts on `MessageHandling`, and escalates `NonException`.
  pub const fn default_directive(self) -> SupervisionDirective {
    match self {
      | Self::MessageHandling => SupervisionDirective::Restart,
      | Self::Initialization | Self::Killed | Self::DeathPact | Self::PostRestart => SupervisionDirective::Stop,
      | Self::NonException => SupervisionDirective::Escalate,
    }
  }
}
