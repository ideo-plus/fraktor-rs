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

use portable_atomic::{AtomicBool, Ordering};

use super::actor_cell::ActorCell;
use super::dispatcher_task_executor::DispatcherTaskExecutor;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::dispatch::ManualExecutor;
use crate::kernel::execution_host::{catch_unwind, context_id};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
use fraktor_actor_port::sync::LockFactory;

/// Clears the inline-execution flag when `pool.execute_default` returns or
/// unwinds.
struct ExecuteGuard<'a>(&'a AtomicBool);

impl Drop for ExecuteGuard<'_> {
  fn drop(&mut self) {
    self.0.store(false, Ordering::Release);
  }
}

/// Runs internal system continuations off the calling thread: queued in a
/// shared list and handed a ticket on the system's default dispatcher pool
/// when one is installed and open, or drained on the next manual drive
/// outside the system's permit otherwise.
///
/// Plays the part of `system.dispatchers.internalDispatcher` for
/// [`CoordinatedShutdown`](crate::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdown)
/// (`CoordinatedShutdown.scala:717`), so a waker never polls a shutdown task
/// synchronously on the waking thread or while the system's permit is held.
pub(crate) struct InternalTaskExecutor {
  this: Weak<Self>,
  tasks: LockCell<VecDeque<Box<dyn FnOnce() + Send>>>,
  manual: Weak<ManualExecutor<ActorCell>>,
  failures: Weak<DispatcherTaskExecutor>,
}

impl InternalTaskExecutor {
  /// Creates an internal executor backed by `manual` and reporting failures
  /// through `failures`.
  pub(crate) fn new(manual: Weak<ManualExecutor<ActorCell>>, failures: Weak<DispatcherTaskExecutor>) -> Arc<Self> {
    Arc::new_cyclic(|this| {
      let tasks = LockCell::new(SpinLockFactory.new_lock(), "InternalTaskExecutor::tasks", VecDeque::new());
      Self { this: this.clone(), tasks, manual, failures }
    })
  }

  /// Returns whether at least one queued task awaits draining.
  pub(crate) fn has_pending(&self) -> bool {
    self.tasks.with(|tasks| !tasks.is_empty())
  }

  /// Runs every queued task in FIFO order, outside any lock.
  pub(crate) fn drain(&self) {
    loop {
      let task = self.tasks.with(VecDeque::pop_front);
      let Some(task) = task else {
        return;
      };
      task();
    }
  }

  /// Drops queued tasks that have not started yet, outside the queue lock.
  pub(crate) fn clear_pending(&self) {
    let pending = self.tasks.with(core::mem::take);
    drop(pending);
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
      let submitter = context_id();
      let in_execute = Arc::new(AtomicBool::new(true));
      let ran_inline = Arc::new(AtomicBool::new(false));
      let ticket_in_execute = Arc::clone(&in_execute);
      let ticket_ran_inline = Arc::clone(&ran_inline);
      let ticket_manual = self.manual.clone();
      let this = self.this.clone();
      let ticket: Box<dyn FnOnce() + Send> = Box::new(move || {
        let manual = ticket_manual.upgrade();
        let same_call = (ticket_in_execute.load(Ordering::Acquire)
          && (submitter.is_none() || context_id() == submitter))
          || manual
            .as_ref()
            .and_then(|manual| manual.pool())
            .is_some_and(|pool| pool.is_default_handing_on_current_context());
        if same_call {
          // The default executor ran this ticket synchronously on the
          // submitting thread (either directly or inside a nested
          // `ExecutionContextExecutor` handing loop, e.g. `InlineTaskExecutor`
          // via `BootstrapSetup`). Leave the task queued for manual driving
          // instead of polling inline on the waking thread (#1229).
          ticket_ran_inline.store(true, Ordering::Release);
          if let Some(manual) = manual {
            manual.notify();
          }
          return;
        }
        drop(manual);
        if let Some(executor) = this.upgrade() {
          executor.drain();
        }
      });
      let dispatched = {
        let _guard = ExecuteGuard(&in_execute);
        matches!(catch_unwind(|| pool.execute_default(ticket)), Ok(Ok(())))
      };
      if dispatched && !ran_inline.load(Ordering::Acquire) {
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
