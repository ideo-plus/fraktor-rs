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

//! The pure action judgment when an inline decider panics.

/// What `Executor::inline_decide` does for the child after an inline decider
/// panics and the panic has been logged.
///
/// Mirrors `post_restart_supervision.qnt` (`InlinePanic`): a child with a live
/// instance is resumed with its own failure cause (never the decider's panic),
/// while a child without an instance stays suspended.
#[derive(Clone, Copy)]
pub enum InlinePanicAction {
  /// Send `Resume` carrying the child's original failure cause.
  ResumeWithChildCause,
  /// Send no command; leave the uncreated child suspended.
  LeaveSuspended,
}

impl InlinePanicAction {
  /// Decides the child action after an inline decider panics.
  pub const fn decide(is_created: bool) -> Self {
    if is_created {
      Self::ResumeWithChildCause
    } else {
      Self::LeaveSuspended
    }
  }
}
