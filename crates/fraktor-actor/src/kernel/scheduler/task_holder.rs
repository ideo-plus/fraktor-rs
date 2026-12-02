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
use crate::kernel::supervision::{FailureCatcher, RunOutcome};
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
  #[cfg_attr(not(test), allow(dead_code))] // Read by WheelState::ingest_queue/advance_bucket via next_tick in Slice C.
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
  #[cfg_attr(not(test), allow(dead_code))]
  pub(crate) fn ticks(&self) -> i32 {
    self.ticks.load(Ordering::Acquire)
  }

  /// Updates the remaining tick count for this holder.
  #[cfg_attr(not(test), allow(dead_code))]
  pub(crate) fn set_ticks(&self, ticks: i32) {
    self.ticks.store(ticks, Ordering::Release);
  }

  /// Returns whether the held task should run synchronously on scheduler close.
  pub(crate) fn runs_on_close(&self) -> bool {
    self.runs_on_close
  }

  /// Attempts to transition `Pending -> Executed` and submit the task to its
  /// [`TaskExecutor`]. Returns `true` only if this call won the transition.
  #[cfg_attr(not(test), allow(dead_code))]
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
  #[cfg_attr(not(test), allow(dead_code))]
  pub(crate) fn run_on_close_directly(&self) -> bool {
    self.run_on_close_with_catcher(None)
  }

  /// Synchronously runs the task during scheduler shutdown, routing panics
  /// through `catcher` when supplied so subsequent close tasks still execute.
  pub(crate) fn run_on_close_with_catcher(&self, catcher: Option<&Arc<dyn FailureCatcher>>) -> bool {
    if !self.runs_on_close {
      return false;
    }
    if self.state.compare_exchange(STATE_PENDING, STATE_EXECUTED, Ordering::AcqRel, Ordering::Acquire).is_err() {
      return false;
    }
    let task = self.task.lock().take();
    if let Some(task) = task {
      if let Some(catcher) = catcher {
        if let RunOutcome::Failed { message, .. } = catcher.run(&mut || task.run()) {
          self.executor.report_failure(&message);
        }
      } else {
        task.run();
      }
      true
    } else {
      false
    }
  }

  /// Drops any pending task reference during shutdown or drop without running
  /// the task or its cancellation callback, breaking reference cycles.
  pub(crate) fn discard(&self) {
    let dropped = self.task.lock().take();
    drop(dropped);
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
