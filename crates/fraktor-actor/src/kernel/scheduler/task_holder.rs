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

//! CAS-backed task holder ensuring execution and cancellation are mutually exclusive.

use alloc::boxed::Box;
use portable_atomic::{AtomicI32, AtomicU8, Ordering};
use spin::Mutex;

use super::{Cancellable, SchedulerTask, TaskExecutor};
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "task_holder_test.rs"]
mod tests;

const STATE_PENDING: u8 = 0;
const STATE_EXECUTED: u8 = 1;
const STATE_CANCELLED: u8 = 2;

/// Holds a scheduled [`SchedulerTask`] and mediates execution vs. cancellation
/// via an atomic 3-state machine (`Pending` -> `Executed` | `Cancelled`).
///
/// Mirrors `LightArrayRevolverScheduler.TaskHolder` without `unsafe`: only the
/// thread winning the compare-and-exchange extracts the task from `task` and
/// dispatches it.
pub(crate) struct TaskHolder {
  state: AtomicU8,
  ticks: AtomicI32,
  task: Mutex<Option<Arc<dyn SchedulerTask>>>,
  executor: Arc<dyn TaskExecutor>,
  runs_on_close: bool,
}

impl TaskHolder {
  /// Creates a pending holder for `task` due in `ticks` ticks.
  pub(crate) fn new(task: Arc<dyn SchedulerTask>, ticks: i32, executor: Arc<dyn TaskExecutor>) -> Self {
    let runs_on_close = task.runs_on_close();
    Self {
      state: AtomicU8::new(STATE_PENDING),
      ticks: AtomicI32::new(ticks),
      task: Mutex::new(Some(task)),
      executor,
      runs_on_close,
    }
  }

  /// Returns the remaining tick count for this holder.
  pub(crate) fn ticks(&self) -> i32 {
    self.ticks.load(Ordering::Acquire)
  }

  /// Updates the remaining tick count for this holder.
  pub(crate) fn set_ticks(&self, ticks: i32) {
    self.ticks.store(ticks, Ordering::Release);
  }

  /// Returns whether the held task should run synchronously on scheduler close.
  pub(crate) fn runs_on_close(&self) -> bool {
    self.runs_on_close
  }

  /// Attempts to transition `Pending -> Executed` and submit the task to its
  /// [`TaskExecutor`]. Returns `true` only if this call won the transition.
  pub(crate) fn execute_task(&self) -> bool {
    if self.state.compare_exchange(STATE_PENDING, STATE_EXECUTED, Ordering::AcqRel, Ordering::Acquire).is_err() {
      return false;
    }
    let task = self.task.lock().take();
    if let Some(task) = task {
      self.executor.execute(Box::new(move || {
        task.run();
      }));
      true
    } else {
      false
    }
  }

  /// Synchronously runs the task during scheduler shutdown if and only if
  /// `runs_on_close` is `true` and the holder is still `Pending`.
  pub(crate) fn run_on_close_directly(&self) -> bool {
    if !self.runs_on_close {
      return false;
    }
    if self.state.compare_exchange(STATE_PENDING, STATE_EXECUTED, Ordering::AcqRel, Ordering::Acquire).is_err() {
      return false;
    }
    let task = self.task.lock().take();
    if let Some(task) = task {
      task.run();
      true
    } else {
      false
    }
  }
}

impl Cancellable for TaskHolder {
  fn cancel(&self) -> bool {
    if self.state.compare_exchange(STATE_PENDING, STATE_CANCELLED, Ordering::AcqRel, Ordering::Acquire).is_err() {
      return false;
    }
    let task = self.task.lock().take();
    if let Some(task) = task {
      self.executor.execute(Box::new(move || {
        task.cancelled();
      }));
    }
    true
  }

  fn is_cancelled(&self) -> bool {
    self.state.load(Ordering::Acquire) == STATE_CANCELLED
  }
}
