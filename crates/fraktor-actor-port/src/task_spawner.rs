// SPDX-License-Identifier: Apache-2.0

use core::future::Future;

/// Runs a task supplied by the caller on an asynchronous executor.
pub trait TaskSpawner {
  /// The executor's failure to finish a spawned task.
  type Error;

  /// A handle that completes when the spawned task has finished.
  type Join<T: Send + 'static>: Future<Output = Result<T, Self::Error>> + Send;

  /// Starts polling the task and returns its join handle.
  fn spawn<T: Send + 'static>(&self, task: impl Future<Output = T> + Send + 'static) -> Self::Join<T>;
}
