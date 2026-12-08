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

//! The pure action judgment of `Executor::fault_resume`.

/// What `Executor::fault_resume` does when a `Resume` command reaches a cell.
///
/// Mirrors Pekko's `FaultHandling.faultResume` (`dungeon/FaultHandling.scala`):
/// an uncreated cell retries creation, a fatally failed cell with a cause
/// recreates with that cause, and any other cell simply unsuspends.
#[derive(Clone, Copy)]
pub enum ResumeAction {
  /// Retry creation because the cell has no live instance yet.
  Create,
  /// Recreate the fatally failed instance using the carried failure cause.
  Recreate,
  /// Unsuspend the mailbox and resume children without recreating.
  Unsuspend,
}

impl ResumeAction {
  /// Decides the action for a `Resume` command given whether the cell has an
  /// instance, whether it failed fatally, and whether the command carries a cause.
  pub const fn decide(is_created: bool, is_failed_fatally: bool, has_cause: bool) -> Self {
    if !is_created {
      Self::Create
    } else if is_failed_fatally && has_cause {
      Self::Recreate
    } else {
      Self::Unsuspend
    }
  }
}
