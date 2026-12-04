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

//! A tokio task that drives a scheduler's wheel.

use core::time::Duration;
use std::sync::Arc;

use fraktor_actor_port::scheduler::{SchedulerTick, TickOutcome};
use tokio::runtime::Handle;
use tokio::task::JoinHandle;

#[cfg(test)]
#[path = "scheduler_test.rs"]
mod tests;

/// The shortest sleep between two steps, so a wheel that reports no wait does
/// not spin the task.
const MIN_SLEEP: Duration = Duration::from_millis(1);

/// Drives a scheduler's wheel on a task of a tokio runtime, through the
/// [`SchedulerTick`] port alone.
///
/// The task calls the next step, and sleeps on the runtime's timer for as long
/// as the wheel reports. It yields to the runtime after each step that
/// advanced, so a busy wheel does not hold a worker. The driver decides only
/// when to call the next step; what a step does stays the scheduler's.
///
/// A step runs on a worker of the runtime, unlike the standard library's
/// driver, which has a thread of its own. A step that blocks, such as one
/// whose callbacks run inline and block, holds that worker for as long, and
/// stops a runtime with a single thread. Which runtime the driver goes on is
/// the assembler's decision (#1069).
pub struct TokioTickDriver {
  scheduler: Arc<dyn SchedulerTick>,
  task: JoinHandle<()>,
}

impl TokioTickDriver {
  /// Spawns a task, on the runtime `handle` names, that advances `scheduler`
  /// until it is closed.
  pub fn start<S: SchedulerTick + 'static>(handle: &Handle, scheduler: Arc<S>) -> Self {
    let scheduler: Arc<dyn SchedulerTick> = scheduler;
    let task = handle.spawn(drive(Arc::clone(&scheduler)));
    Self { scheduler, task }
  }

  /// Closes the scheduler and stops the task at its next wait. Calling
  /// `close` more than once is the same as once.
  ///
  /// It does not wait for the task to end, unlike the standard library's
  /// driver, which joins its thread: a step already running when `close`
  /// returns finishes after it, and may still run the callbacks it took from
  /// the wheel. `close` is therefore not the point after which those
  /// callbacks' resources may be torn down (#1069).
  pub fn close(&self) {
    self.scheduler.close();
    self.task.abort();
  }
}

impl Drop for TokioTickDriver {
  fn drop(&mut self) {
    self.close();
  }
}

async fn drive(scheduler: Arc<dyn SchedulerTick>) {
  loop {
    match scheduler.next_tick() {
      | TickOutcome::Advanced => tokio::task::yield_now().await,
      | TickOutcome::Sleep(duration) => {
        if scheduler.is_closed() {
          break;
        }
        tokio::time::sleep(duration.max(MIN_SLEEP)).await;
      },
      | TickOutcome::Stopped => break,
    }
  }
}
