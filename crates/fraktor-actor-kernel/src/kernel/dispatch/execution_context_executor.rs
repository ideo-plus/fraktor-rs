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
use crate::kernel::sync::Arc;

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
#[derive(Default)]
struct Handing {
  tasks: spin::Mutex<VecDeque<Box<dyn FnOnce() + Send>>>,
  active: AtomicBool,
}

impl ExecutionContextExecutor {
  pub(crate) fn new(context: Arc<dyn TaskExecutor>) -> Self {
    Self { context, handing: Arc::new(Handing::default()) }
  }
}

impl DispatcherExecutor for ExecutionContextExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution> {
    self.handing.tasks.lock().push_back(task);
    while !self.handing.active.swap(true, Ordering::AcqRel) {
      loop {
        let next = self.handing.tasks.lock().pop_front();
        match next {
          | Some(task) => self.context.execute(task),
          | None => break,
        }
      }
      self.handing.active.store(false, Ordering::Release);
      if self.handing.tasks.lock().is_empty() {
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
}
