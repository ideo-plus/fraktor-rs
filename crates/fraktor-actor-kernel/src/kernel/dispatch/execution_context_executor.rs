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

//! The executor of a dispatcher that runs on an execution context.

use alloc::boxed::Box;
use alloc::collections::VecDeque;

use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution};

use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::scheduler::TaskExecutor;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

/// Runs the mailboxes of a dispatcher on the execution context a
/// `BootstrapSetup` gives, as Pekko's `DefaultExecutorServiceConfigurator`
/// wraps `defaultExecutionContext`. It never refuses a task, as
/// `ec.execute(command)` does not, and its shutdown leaves the context to
/// its owner.
///
/// A context may run a task on the caller's thread before `execute`
/// returns. A mailbox run that hands its next run over from inside, as a run
/// with messages left does, would then nest one call deeper per run. The
/// tasks are therefore handed to the context one after another from a
/// single loop: a task submitted while another is being handed over waits
/// in the list and the loop hands it over next, as Pekko's batching
/// `ExecutionContexts.parasitic` does.
#[derive(Clone)]
pub(crate) struct ExecutionContextExecutor {
  context: Arc<dyn TaskExecutor>,
  handing: Arc<Handing>,
}

/// The tasks waiting to be handed to the context, and whether a caller is
/// handing them over.
struct Handing {
  tasks: LockCell<VecDeque<Box<dyn FnOnce() + Send>>>,
  active: AtomicBool,
}

impl Handing {
  fn new() -> Self {
    Self {
      tasks: LockCell::new(SpinLockFactory.new_lock(), "ExecutionContextExecutor::tasks", VecDeque::new()),
      active: AtomicBool::new(false),
    }
  }
}

/// Lets the next caller hand the tasks over once this one stops, also when
/// the context unwinds out of `execute`: the tasks left in the list then
/// go with the next task submitted.
struct HandingOver<'a>(&'a AtomicBool);

impl Drop for HandingOver<'_> {
  fn drop(&mut self) {
    self.0.store(false, Ordering::Release);
  }
}

impl ExecutionContextExecutor {
  pub(crate) fn new(context: Arc<dyn TaskExecutor>) -> Self {
    Self { context, handing: Arc::new(Handing::new()) }
  }
}

impl DispatcherExecutor for ExecutionContextExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution> {
    self.handing.tasks.with(|tasks| tasks.push_back(task));
    while !self.handing.active.swap(true, Ordering::AcqRel) {
      let handing_over = HandingOver(&self.handing.active);
      loop {
        let next = self.handing.tasks.with(VecDeque::pop_front);
        match next {
          | Some(task) => self.context.execute(task),
          | None => break,
        }
      }
      drop(handing_over);
      if self.handing.tasks.with(|tasks| tasks.is_empty()) {
        break;
      }
    }
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for ExecutionContextExecutor {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  /// The system registers this executor only for the default dispatcher,
  /// which cannot be pinned, so no pinned actor runs on it.
  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}
