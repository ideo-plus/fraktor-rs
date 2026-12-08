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

//! Makes a fixed pool of threads for each dispatcher that asks.

use alloc::boxed::Box;
use core::num::NonZeroUsize;

use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorConfig, DispatcherExecutorFactory, ParallelismFactor};

use crate::thread_pool_config::scaled_pool_size;
use crate::thread_pool_executor::ThreadPoolExecutor;

#[cfg(test)]
#[path = "thread_pool_executor_factory_test.rs"]
mod tests;

const DEFAULT_PARALLELISM_MIN: usize = 8;
const DEFAULT_PARALLELISM_FACTOR: f64 = 3.0;
const DEFAULT_PARALLELISM_MAX: usize = 64;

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

  /// Resolves the thread count for `config` using Pekko's default bounds
  /// (`min = 8`, `factor = 3.0`, `max = 64`) for unset fields.
  #[must_use]
  pub fn threads_for_config(config: &DispatcherExecutorConfig) -> NonZeroUsize {
    let count = match config {
      | DispatcherExecutorConfig::ForkJoin(cfg) => {
        let min = cfg.parallelism_min.map_or(DEFAULT_PARALLELISM_MIN, NonZeroUsize::get);
        let factor = cfg.parallelism_factor.map_or(DEFAULT_PARALLELISM_FACTOR, ParallelismFactor::get);
        let max = cfg.parallelism_max.map_or(DEFAULT_PARALLELISM_MAX, NonZeroUsize::get);
        scaled_pool_size(min, factor, max)
      },
      | DispatcherExecutorConfig::ThreadPool(cfg) => {
        if let Some(fixed) = cfg.fixed_pool_size {
          fixed.get()
        } else {
          let min = cfg.core_pool_size_min.map_or(DEFAULT_PARALLELISM_MIN, NonZeroUsize::get);
          let factor = cfg.core_pool_size_factor.map_or(DEFAULT_PARALLELISM_FACTOR, ParallelismFactor::get);
          let max = cfg.core_pool_size_max.map_or(DEFAULT_PARALLELISM_MAX, NonZeroUsize::get);
          scaled_pool_size(min, factor, max)
        }
      },
    };
    NonZeroUsize::new(count).unwrap_or(NonZeroUsize::MIN)
  }
}

impl DispatcherExecutorFactory for ThreadPoolExecutorFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::new(name, self.threads))
  }

  fn create_with_config(&self, name: &str, config: &DispatcherExecutorConfig) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::new(name, Self::threads_for_config(config)))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::new(name, NonZeroUsize::MIN))
  }
}
