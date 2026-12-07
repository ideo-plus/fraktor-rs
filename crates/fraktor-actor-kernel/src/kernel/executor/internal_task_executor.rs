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

//! The system's internal [`TaskExecutor`] for non-reentrant continuations.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use core::any::Any;

use portable_atomic::{AtomicUsize, Ordering};

use super::actor_cell::ActorCell;
use super::dispatcher_task_executor::DispatcherTaskExecutor;
use crate::kernel::dispatch::ManualExecutor;
use crate::kernel::scheduler::TaskExecutor;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
use fraktor_actor_port::sync::LockFactory;

/// Decrements `InternalTaskExecutor::active` when a popped task returns or
/// unwinds.
struct ActiveGuard<'a>(&'a AtomicUsize);

impl Drop for ActiveGuard<'_> {
  fn drop(&mut self) {
    self.0.fetch_sub(1, Ordering::AcqRel);
  }
}

/// Runs internal system continuations off the calling thread: queued in a
/// shared list and handed a ticket on the system's default dispatcher pool
/// when one is installed and open, or drained on the next manual drive
/// outside the system's permit otherwise.
///
/// Plays the part of `system.dispatchers.internalDispatcher` for
/// [`CoordinatedShutdown`](crate::kernel::actor_system::coordinated_shutdown::CoordinatedShutdown)
/// (`CoordinatedShutdown.scala:717`), so a waker never polls a shutdown task
/// synchronously on the waking thread or while the system's permit is held.
pub(crate) struct InternalTaskExecutor {
  this: Weak<Self>,
  tasks: LockCell<VecDeque<Box<dyn FnOnce() + Send>>>,
  active: AtomicUsize,
  manual: Weak<ManualExecutor<ActorCell>>,
  failures: Weak<DispatcherTaskExecutor>,
}

impl InternalTaskExecutor {
  /// Creates an internal executor backed by `manual` and reporting failures
  /// through `failures`.
  pub(crate) fn new(manual: Weak<ManualExecutor<ActorCell>>, failures: Weak<DispatcherTaskExecutor>) -> Arc<Self> {
    Arc::new_cyclic(|this| {
      let tasks = LockCell::new(SpinLockFactory.new_lock(), "InternalTaskExecutor::tasks", VecDeque::new());
      Self { this: this.clone(), tasks, active: AtomicUsize::new(0), manual, failures }
    })
  }

  /// Returns whether at least one queued task awaits draining.
  pub(crate) fn has_pending(&self) -> bool {
    self.tasks.with(|tasks| !tasks.is_empty())
  }

  /// Runs every queued task in FIFO order, outside any lock.
  pub(crate) fn drain(&self) {
    loop {
      let task = self.tasks.with(|tasks| {
        let task = tasks.pop_front();
        if task.is_some() {
          self.active.fetch_add(1, Ordering::AcqRel);
        }
        task
      });
      let Some(task) = task else {
        return;
      };
      let _guard = ActiveGuard(&self.active);
      task();
    }
  }

  /// Drains queued tasks and waits for any internal task currently running on
  /// a pool thread to finish, for callers finishing system termination
  /// (`terminate_and_run`, `Drop`).
  pub(crate) fn drain_and_wait(&self) {
    loop {
      self.drain();
      if self.active.load(Ordering::Acquire) == 0 && !self.has_pending() {
        return;
      }
      core::hint::spin_loop();
    }
  }
}

impl TaskExecutor for InternalTaskExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) {
    let Some(manual) = self.manual.upgrade() else {
      drop(task);
      return;
    };
    self.tasks.with(|tasks| tasks.push_back(task));
    if let Some(pool) = manual.pool() {
      let this = self.this.clone();
      let ticket: Box<dyn FnOnce() + Send> = Box::new(move || {
        if let Some(executor) = this.upgrade() {
          executor.drain();
        }
      });
      if pool.execute_default(ticket).is_ok() {
        return;
      }
    }
    manual.notify();
  }

  fn report_failure(&self, message: Option<&str>) {
    if let Some(failures) = self.failures.upgrade() {
      failures.report_failure(message);
    }
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    if let Some(failures) = self.failures.upgrade() {
      failures.report_failure_with_cause(message, cause_type, cause);
    }
  }
}
