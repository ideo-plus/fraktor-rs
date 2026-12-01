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

//! Task trait accepted by [`Scheduler`](super::Scheduler).

/// A unit of work scheduled on a [`Scheduler`](super::Scheduler).
///
/// Mirrors Pekko's `Runnable` / `Scheduler.TaskRunOnClose` /
/// `LightArrayRevolverScheduler.SchedulerTask` contract in a single `no_std`
/// trait. Plain tasks inherit an empty [`cancelled`](Self::cancelled) hook and
/// `runs_on_close() == false`.
pub trait SchedulerTask: Send + Sync {
  /// Executes the scheduled task body.
  fn run(&self);

  /// Called via [`TaskExecutor`](super::TaskExecutor) when the task is
  /// cancelled before execution.
  ///
  /// Whether this runs asynchronously or synchronously before `cancel()`
  /// returns depends on the [`TaskExecutor`](super::TaskExecutor)
  /// implementation (for example, [`InlineTaskExecutor`](super::InlineTaskExecutor)
  /// executes it inline on the cancelling thread).
  fn cancelled(&self) {}

  /// Returns `true` if this task should execute synchronously when the
  /// scheduler closes, mirroring `Scheduler.TaskRunOnClose`.
  fn runs_on_close(&self) -> bool {
    false
  }
}
