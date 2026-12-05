//! Makes a fixed pool of threads for each dispatcher that asks.

use alloc::boxed::Box;
use core::num::NonZeroUsize;

use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory};

use crate::thread_pool_executor::ThreadPoolExecutor;

#[cfg(test)]
#[path = "thread_pool_executor_factory_test.rs"]
mod tests;

/// Makes a [`ThreadPoolExecutor`] of a fixed number of threads.
///
/// Mirrors Pekko's `ThreadPoolExecutorConfigurator` with `fixed-pool-size`
/// (`AbstractDispatcher.scala`); [`scaled_pool_size`](crate::scaled_pool_size)
/// gives the number the way `ThreadPoolConfig.scaledPoolSize` does. A
/// pinned dispatcher asks for one thread.
#[derive(Clone, Copy, Debug)]
pub struct ThreadPoolExecutorFactory {
  threads: NonZeroUsize,
}

impl ThreadPoolExecutorFactory {
  /// A factory of pools of `threads` threads.
  #[must_use]
  pub const fn new(threads: NonZeroUsize) -> Self {
    Self { threads }
  }
}

impl DispatcherExecutorFactory for ThreadPoolExecutorFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::new(name, self.threads))
  }
}
