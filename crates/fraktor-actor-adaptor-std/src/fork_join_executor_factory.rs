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

//! Makes a fixed pool of fork-join workers for each dispatcher that asks.

use alloc::boxed::Box;
use core::num::NonZeroUsize;

use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory};

use crate::fork_join_executor::ForkJoinExecutor;
use crate::thread_pool_config::scaled_pool_size;
use crate::thread_pool_executor::ThreadPoolExecutor;

#[cfg(test)]
#[path = "fork_join_executor_factory_test.rs"]
mod tests;

/// Makes FIFO fork-join executors of a fixed number of workers.
///
/// Mirrors Pekko's `ForkJoinExecutorConfigurator` with
/// `task-peeking-mode = "FIFO"` (`ForkJoinExecutorConfigurator.scala`);
/// [`scaled_pool_size`](crate::scaled_pool_size) gives the number the way
/// `parallelism-min`, `parallelism-factor` and `parallelism-max` do. Each
/// pool keeps its workers until shutdown and does not shrink when they are
/// idle, and a worker that blocks is not compensated by another thread, so
/// blocking work belongs on a
/// [`default_blocking_io_dispatcher`](crate::ThreadPoolExecutorFactory::default_blocking_io_dispatcher).
/// A pinned dispatcher gets its own one-thread [`ThreadPoolExecutor`], as
/// Pekko's `PinnedDispatcher` does.
#[derive(Clone, Copy, Debug)]
pub struct ForkJoinExecutorFactory {
  threads: NonZeroUsize,
}

impl ForkJoinExecutorFactory {
  /// A factory of pools of `threads` workers.
  #[must_use]
  pub const fn new(threads: NonZeroUsize) -> Self {
    Self { threads }
  }

  /// A factory sized by Pekko v2.0.0's `default-dispatcher`
  /// `fork-join-executor` defaults (`reference.conf:476-486`:
  /// `parallelism-min = 8`, `parallelism-factor = 1.0`, `parallelism-max = 64`).
  #[must_use]
  pub fn default_dispatcher() -> Self {
    Self::scaled(8)
  }

  /// A factory sized by Pekko v2.0.0's `internal-dispatcher`
  /// `fork-join-executor` defaults (`reference.conf:643-653`:
  /// `parallelism-min = 4`, `parallelism-factor = 1.0`, `parallelism-max = 64`).
  #[must_use]
  pub fn internal_dispatcher() -> Self {
    Self::scaled(4)
  }

  /// Returns the number of workers each pool this factory creates starts.
  #[must_use]
  pub const fn threads(&self) -> NonZeroUsize {
    self.threads
  }

  fn scaled(floor: usize) -> Self {
    let size = scaled_pool_size(floor, 1.0, 64);
    Self::new(NonZeroUsize::new(size).unwrap_or(NonZeroUsize::MIN))
  }
}

impl DispatcherExecutorFactory for ForkJoinExecutorFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ForkJoinExecutor::new(name, self.threads))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::new(name, NonZeroUsize::MIN))
  }
}
