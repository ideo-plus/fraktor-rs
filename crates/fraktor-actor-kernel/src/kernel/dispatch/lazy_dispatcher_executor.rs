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

//! The executor of a thread pool dispatcher, shut down once it stays without
//! inhabitants for its `shutdown-timeout`, and made again when work comes
//! back (#1513).

use alloc::boxed::Box;
use alloc::string::String;
use core::time::Duration;

use fraktor_actor_kernel_domain::dispatch::{DispatcherLifecycle, LifecycleStep};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution};
use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::actor::scheduler::{
  InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "lazy_dispatcher_executor_test.rs"]
mod tests;

/// The `shutdown-timeout` of Pekko's `default-dispatcher`
/// (`reference.conf:617-618`), which every dispatcher inherits unless its
/// own configuration sets one.
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

struct LazyState {
  executor: Option<Arc<dyn DispatcherExecutor>>,
  lifecycle: DispatcherLifecycle,
}

/// The lifecycle events that may shut the executor down or schedule its
/// shutdown.
#[derive(Clone, Copy)]
enum Event {
  Detach,
  TimerFired,
  ScheduleRefused,
  Terminate,
}

/// The executor of one thread pool dispatcher, with the inhabitants that keep
/// it alive.
///
/// Plays Pekko's `Dispatcher` with its `LazyExecutorServiceDelegate`
/// (`Dispatcher.scala:52-56, 103-113, 146-150`) and the shutdown schedule of
/// `MessageDispatcher` (`AbstractDispatcher.scala:196-305`). An attached
/// mailbox and a task that runs are inhabitants. Once the last one leaves,
/// the system's scheduler gets a shutdown action that runs after
/// `shutdown_timeout`; when it finds no inhabitant it shuts the executor
/// down, and the next caller that holds an inhabitant makes a new one with
/// the factory. The decisions are [`DispatcherLifecycle`]'s; this type takes
/// them under its lock and makes, shuts down and schedules outside it.
pub(crate) struct LazyDispatcherExecutor {
  name: String,
  factory: Arc<dyn DispatcherExecutorFactory>,
  shutdown_timeout: Duration,
  scheduler: Weak<LightArrayRevolverScheduler>,
  state: LockCell<LazyState>,
  this: Weak<Self>,
}

impl LazyDispatcherExecutor {
  /// A dispatcher whose executors `factory` makes with threads named after
  /// `name`, which shuts its executor down `shutdown_timeout` after its last
  /// inhabitant left, as `scheduler` counts it. No executor exists until an
  /// inhabitant asks for one.
  pub(crate) fn new(
    name: String,
    factory: Arc<dyn DispatcherExecutorFactory>,
    shutdown_timeout: Duration,
    scheduler: Weak<LightArrayRevolverScheduler>,
  ) -> Arc<Self> {
    Arc::new_cyclic(|this| Self {
      name,
      factory,
      shutdown_timeout,
      scheduler,
      state: LockCell::new(
        SpinLockFactory.new_lock(),
        "LazyDispatcherExecutor::state",
        LazyState { executor: None, lifecycle: DispatcherLifecycle::new() },
      ),
      this: this.clone(),
    })
  }

  /// Adds an inhabitant: an actor attaches (`MessageDispatcher.register`).
  pub(crate) fn attach(&self) {
    self.state.with(|state| state.lifecycle.attach());
  }

  /// Removes an inhabitant (`unregister`, `taskCleanup`), and schedules the
  /// shutdown when it was the last.
  pub(crate) fn detach(&self) {
    self.apply(Event::Detach);
  }

  /// Returns the executor for a caller that holds an inhabitant, made with
  /// the factory when none exists, or `None` when no inhabitant is left.
  pub(crate) fn executor(&self) -> Option<Arc<dyn DispatcherExecutor>> {
    let (existing, create) = self.state.with(|state| match &state.executor {
      | Some(executor) => (Some(Arc::clone(executor)), false),
      | None => {
        let step = state.lifecycle.ensure_executor();
        // Live without an executor: another holder is making one. Both make
        // one, and the second to install it shuts its own down.
        let making = state.lifecycle.is_live() && state.lifecycle.inhabitants() > 0;
        (None, step == LifecycleStep::CreateExecutor || making)
      },
    });
    if existing.is_some() || !create {
      return existing;
    }
    let made: Arc<dyn DispatcherExecutor> = Arc::from(self.factory.create(&self.name));
    let installed = self.state.with(|state| {
      if let Some(winner) = &state.executor {
        return Err(Arc::clone(winner));
      }
      state.lifecycle.ensure_executor();
      Ok(state.executor.replace(Arc::clone(&made)))
    });
    match installed {
      | Ok(previous) => {
        drop(previous);
        Some(made)
      },
      | Err(winner) => {
        made.shutdown();
        drop(made);
        Some(winner)
      },
    }
  }

  /// Runs `task` on the executor, as an inhabitant until it ends, and tries
  /// once more when the executor refuses it (`unbatchedExecute`,
  /// `Dispatcher.executeTask`).
  ///
  /// # Errors
  ///
  /// Returns the task when the executor refused it twice. Its inhabitant has
  /// left by then.
  pub(crate) fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution> {
    self.attach();
    let cleanup = TaskCleanup { target: self.this.clone() };
    let invocation: Box<dyn FnOnce() + Send> = Box::new(move || {
      let cleanup = cleanup;
      task();
      drop(cleanup);
    });
    let Some(executor) = self.executor() else {
      return Err(RejectedExecution::new(invocation));
    };
    match executor.execute(invocation) {
      | Ok(()) => Ok(()),
      | Err(refused) => match self.executor() {
        | Some(again) => again.execute(refused.into_task()),
        | None => Err(refused),
      },
    }
  }

  /// The shutdown action ran after `shutdown_timeout` (`shutdownAction.run`).
  pub(crate) fn shutdown_timer_fired(&self) {
    self.apply(Event::TimerFired);
  }

  /// The scheduler refused the shutdown action or dropped it unrun.
  pub(crate) fn shutdown_timer_lost(&self) {
    self.apply(Event::ScheduleRefused);
  }

  /// Shuts the executor down for a system that terminates. A task handed
  /// over afterwards makes a new executor, which shuts down once the task
  /// ends, as the system's scheduler then refuses the timer.
  pub(crate) fn terminate(&self) {
    self.apply(Event::Terminate);
  }

  fn apply(&self, event: Event) {
    let (step, retired) = self.state.with(|state| {
      let step = match event {
        | Event::Detach => state.lifecycle.detach(),
        | Event::TimerFired => state.lifecycle.shutdown_timer_fired(),
        | Event::ScheduleRefused => state.lifecycle.schedule_refused(),
        | Event::Terminate => state.lifecycle.terminate(),
      };
      let retired = if step == LifecycleStep::ShutdownExecutor { state.executor.take() } else { None };
      (step, retired)
    });
    if let Some(executor) = retired {
      executor.shutdown();
      drop(executor);
    }
    if step == LifecycleStep::ScheduleShutdown {
      self.schedule_shutdown();
    }
  }

  /// Hands the system's scheduler the shutdown action
  /// (`scheduleShutdownAction`). When the scheduler is gone or refuses it,
  /// as after it closed, the dispatcher shuts down at once if idle.
  ///
  /// A refused action is dropped by the scheduler, and its `Drop` reports
  /// the refusal.
  fn schedule_shutdown(&self) {
    let Some(scheduler) = self.scheduler.upgrade() else {
      self.shutdown_timer_lost();
      return;
    };
    let timer = ShutdownTimer { target: self.this.clone(), armed: AtomicBool::new(true) };
    let task: Arc<dyn SchedulerTask> = Arc::from(Box::new(timer) as Box<dyn SchedulerTask>);
    let inline: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
    let scheduled = scheduler.schedule_once(self.shutdown_timeout, task, inline);
    drop(scheduler);
    drop(scheduled);
  }
}

/// The inhabitant of a task: it leaves when the task ends, or when the task
/// is dropped without running.
struct TaskCleanup {
  target: Weak<LazyDispatcherExecutor>,
}

impl Drop for TaskCleanup {
  fn drop(&mut self) {
    if let Some(target) = self.target.upgrade() {
      target.detach();
    }
  }
}

/// The shutdown action of a dispatcher (`shutdownAction`), a task the
/// scheduler runs on close (`Scheduler.TaskRunOnClose`). Dropped without
/// running, it counts as refused, so that no dispatcher waits for a timer
/// that never comes.
struct ShutdownTimer {
  target: Weak<LazyDispatcherExecutor>,
  armed: AtomicBool,
}

impl ShutdownTimer {
  fn disarm(&self) -> bool {
    self.armed.swap(false, Ordering::AcqRel)
  }
}

impl SchedulerTask for ShutdownTimer {
  fn run(&self) {
    if self.disarm() {
      if let Some(target) = self.target.upgrade() {
        target.shutdown_timer_fired();
      }
    }
  }

  fn runs_on_close(&self) -> bool {
    true
  }
}

impl Drop for ShutdownTimer {
  fn drop(&mut self) {
    if self.disarm() {
      if let Some(target) = self.target.upgrade() {
        target.shutdown_timer_lost();
      }
    }
  }
}
