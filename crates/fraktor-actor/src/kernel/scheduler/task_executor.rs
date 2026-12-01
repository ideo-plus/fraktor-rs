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

//! Execution port used by the scheduler to run due tasks and cancellation hooks.

use alloc::boxed::Box;

/// Executes work submitted by a [`Scheduler`](super::Scheduler).
///
/// Mirrors the `ExecutionContext` argument of Pekko's `Scheduler` methods.
pub trait TaskExecutor: Send + Sync {
  /// Runs `task` on this executor.
  fn execute(&self, task: Box<dyn FnOnce() + Send>);

  /// Reports an execution failure message.
  fn report_failure(&self, _message: &str) {}
}
