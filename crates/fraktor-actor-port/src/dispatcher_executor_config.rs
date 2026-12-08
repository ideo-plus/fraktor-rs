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

//! Executor kind and sizing parameters for a configured dispatcher.

use core::num::NonZeroUsize;

use crate::fork_join_executor_config::ForkJoinExecutorConfig;
use crate::thread_pool_executor_config::ThreadPoolExecutorConfig;

/// Executor kind and sizing parameters configured on a dispatcher section or
/// deployment `pool-dispatcher` section (`reference.conf`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DispatcherExecutorConfig {
  /// Mirrors `executor = "fork-join-executor"` and `fork-join-executor { ... }`.
  ForkJoin(ForkJoinExecutorConfig),
  /// Mirrors `executor = "thread-pool-executor"` and `thread-pool-executor { ... }`.
  ThreadPool(ThreadPoolExecutorConfig),
}

impl DispatcherExecutorConfig {
  /// Builds a `fork-join-executor` configuration.
  #[must_use]
  pub const fn fork_join(config: ForkJoinExecutorConfig) -> Self {
    Self::ForkJoin(config)
  }

  /// Builds a `thread-pool-executor` configuration.
  #[must_use]
  pub const fn thread_pool(config: ThreadPoolExecutorConfig) -> Self {
    Self::ThreadPool(config)
  }

  /// Builds a `thread-pool-executor` configuration with a fixed thread count.
  #[must_use]
  pub const fn fixed_pool(threads: NonZeroUsize) -> Self {
    Self::ThreadPool(ThreadPoolExecutorConfig::new().with_fixed_pool_size(threads))
  }

  /// Fills unset fields from `fallback` when both configurations select the
  /// same executor kind; otherwise `self` takes precedence.
  #[must_use]
  pub const fn with_fallback(self, fallback: Self) -> Self {
    match (self, fallback) {
      | (Self::ForkJoin(primary), Self::ForkJoin(secondary)) => Self::ForkJoin(primary.with_fallback(secondary)),
      | (Self::ThreadPool(primary), Self::ThreadPool(secondary)) => Self::ThreadPool(primary.with_fallback(secondary)),
      | (primary, _) => primary,
    }
  }
}
