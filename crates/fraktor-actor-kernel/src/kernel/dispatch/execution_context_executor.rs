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
