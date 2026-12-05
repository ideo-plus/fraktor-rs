//! The port that makes the executor of a dispatcher.

use alloc::boxed::Box;

use crate::dispatcher_executor::DispatcherExecutor;

/// Makes the executor a dispatcher runs its mailboxes on.
///
/// Plays the part of Pekko's `ExecutorServiceFactoryProvider`
/// (`AbstractDispatcher.scala`), which a dispatcher's configurator asks for
/// the `ExecutorService` of the dispatcher. The kernel cannot start threads,
/// and the names of the threads (`<system name>-<dispatcher id>`, as Pekko's
/// `MonitorableThreadFactory` names them) are known only once the system
/// starts, so a system takes the way to make the executor and makes it then.
pub trait DispatcherExecutorFactory: Send + Sync {
  /// Returns a new executor whose threads are named after `name`.
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor>;
}
