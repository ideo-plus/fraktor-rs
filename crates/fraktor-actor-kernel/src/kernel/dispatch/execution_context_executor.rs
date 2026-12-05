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

use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution};

use crate::kernel::scheduler::TaskExecutor;
use crate::kernel::sync::Arc;

/// Runs the mailboxes of a dispatcher on the execution context a
/// `BootstrapSetup` gives, as Pekko's `DefaultExecutorServiceConfigurator`
/// wraps `defaultExecutionContext`. It never refuses a task, as
/// `ec.execute(command)` does not, and its shutdown leaves the context to
/// its owner.
#[derive(Clone)]
pub(crate) struct ExecutionContextExecutor {
  context: Arc<dyn TaskExecutor>,
}

impl ExecutionContextExecutor {
  pub(crate) fn new(context: Arc<dyn TaskExecutor>) -> Self {
    Self { context }
  }
}

impl DispatcherExecutor for ExecutionContextExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution> {
    self.context.execute(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for ExecutionContextExecutor {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}
