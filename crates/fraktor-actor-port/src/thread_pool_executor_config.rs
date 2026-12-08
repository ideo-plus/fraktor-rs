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

//! Parameters of a `thread-pool-executor` dispatcher section.

use core::num::NonZeroUsize;

use crate::parallelism_factor::ParallelismFactor;

/// Sizing parameters of a `thread-pool-executor` section (`reference.conf`).
///
/// When `fixed_pool_size` is `Some`, it overrides the factor-based bounds as
/// Pekko's `ThreadPoolExecutorConfigurator` does (`AbstractDispatcher.scala:583`).
/// Otherwise fields left as `None` inherit the fallback section or Pekko's
/// defaults (`core-pool-size-min = 8`, `core-pool-size-factor = 3.0`,
/// `core-pool-size-max = 64`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ThreadPoolExecutorConfig {
  /// Fixed thread count (`fixed-pool-size`), overriding the scaled bounds.
  pub fixed_pool_size: Option<NonZeroUsize>,
  /// Minimum core pool size (`core-pool-size-min`).
  pub core_pool_size_min: Option<NonZeroUsize>,
  /// Multiplier applied to available processors (`core-pool-size-factor`).
  pub core_pool_size_factor: Option<ParallelismFactor>,
  /// Maximum core pool size (`core-pool-size-max`).
  pub core_pool_size_max: Option<NonZeroUsize>,
}

impl ThreadPoolExecutorConfig {
  /// Creates an empty configuration whose fields all inherit defaults.
  #[must_use]
  pub const fn new() -> Self {
    Self { fixed_pool_size: None, core_pool_size_min: None, core_pool_size_factor: None, core_pool_size_max: None }
  }

  /// Sets `fixed-pool-size`.
  #[must_use]
  pub const fn with_fixed_pool_size(mut self, threads: NonZeroUsize) -> Self {
    self.fixed_pool_size = Some(threads);
    self
  }

  /// Sets `core-pool-size-min`.
  #[must_use]
  pub const fn with_core_pool_size_min(mut self, min: NonZeroUsize) -> Self {
    self.core_pool_size_min = Some(min);
    self
  }

  /// Sets `core-pool-size-factor`.
  #[must_use]
  pub const fn with_core_pool_size_factor(mut self, factor: ParallelismFactor) -> Self {
    self.core_pool_size_factor = Some(factor);
    self
  }

  /// Sets `core-pool-size-max`.
  #[must_use]
  pub const fn with_core_pool_size_max(mut self, max: NonZeroUsize) -> Self {
    self.core_pool_size_max = Some(max);
    self
  }

  /// Fills unset fields from `fallback`, matching `Config.withFallback`.
  #[must_use]
  pub const fn with_fallback(self, fallback: Self) -> Self {
    Self {
      fixed_pool_size: match self.fixed_pool_size {
        | Some(v) => Some(v),
        | None => fallback.fixed_pool_size,
      },
      core_pool_size_min: match self.core_pool_size_min {
        | Some(v) => Some(v),
        | None => fallback.core_pool_size_min,
      },
      core_pool_size_factor: match self.core_pool_size_factor {
        | Some(v) => Some(v),
        | None => fallback.core_pool_size_factor,
      },
      core_pool_size_max: match self.core_pool_size_max {
        | Some(v) => Some(v),
        | None => fallback.core_pool_size_max,
      },
    }
  }
}
