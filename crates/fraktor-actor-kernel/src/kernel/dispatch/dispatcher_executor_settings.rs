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

//! Executor parameters and throughput configured on a dispatcher section.

use fraktor_actor_port::DispatcherExecutorConfig;

use crate::kernel::dispatch::Throughput;

/// Executor kind, sizing parameters, and batch throughput configured on a
/// dispatcher section or a deployment `pool-dispatcher` section.
///
/// Mirrors the executor and `throughput` keys of a Pekko dispatcher section
/// (`Dispatchers.config`, `Dispatchers.scala:218-232`): any field left as
/// `None` falls back to the default dispatcher's values when the executor is
/// lazily created.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DispatcherExecutorSettings {
  /// Executor kind and sizing parameters, when specified on this section.
  pub executor: Option<DispatcherExecutorConfig>,
  /// Batch throughput override, when specified on this section.
  pub throughput: Option<Throughput>,
}

impl DispatcherExecutorSettings {
  /// Creates empty settings whose fields all inherit from fallback defaults.
  #[must_use]
  pub const fn new() -> Self {
    Self { executor: None, throughput: None }
  }

  /// Returns whether neither executor parameters nor throughput are set.
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.executor.is_none() && self.throughput.is_none()
  }

  /// Sets the executor kind and sizing parameters.
  #[must_use]
  pub const fn with_executor(mut self, executor: DispatcherExecutorConfig) -> Self {
    self.executor = Some(executor);
    self
  }

  /// Sets the batch throughput override.
  #[must_use]
  pub const fn with_throughput(mut self, throughput: Throughput) -> Self {
    self.throughput = Some(throughput);
    self
  }

  /// Fills unset fields from `fallback`, matching `Config.withFallback`.
  #[must_use]
  pub const fn with_fallback(self, fallback: Self) -> Self {
    let executor = match (self.executor, fallback.executor) {
      | (Some(primary), Some(secondary)) => Some(primary.with_fallback(secondary)),
      | (Some(primary), None) => Some(primary),
      | (None, secondary) => secondary,
    };
    let throughput = match self.throughput {
      | Some(value) => Some(value),
      | None => fallback.throughput,
    };
    Self { executor, throughput }
  }
}
