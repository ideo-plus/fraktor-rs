// SPDX-License-Identifier: Apache-2.0

use core::future::Future;

use fraktor_actor_port::TaskSpawner;
use tokio::runtime::Handle;
use tokio::task::{JoinError, JoinHandle};

/// Places a task on the Tokio runtime selected by the caller.
pub struct TokioSpawner(Handle);

impl TokioSpawner {
  /// Uses the runtime named by `handle`.
  pub fn new(handle: &Handle) -> Self {
    Self(handle.clone())
  }
}

impl TaskSpawner for TokioSpawner {
  type Error = JoinError;
  type Join<T: Send + 'static> = JoinHandle<T>;

  fn spawn<T: Send + 'static>(&self, task: impl Future<Output = T> + Send + 'static) -> JoinHandle<T> {
    self.0.spawn(task)
  }
}
