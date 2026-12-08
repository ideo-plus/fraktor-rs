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

//! Parameters of a `fork-join-executor` dispatcher section.

use core::num::NonZeroUsize;

use crate::parallelism_factor::ParallelismFactor;

/// Sizing parameters of a `fork-join-executor` section (`reference.conf`).
///
/// Fields left as `None` inherit the fallback section or Pekko's defaults
/// (`parallelism-min = 8`, `parallelism-factor = 3.0`, `parallelism-max = 64`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ForkJoinExecutorConfig {
  /// Minimum number of threads (`parallelism-min`).
  pub parallelism_min: Option<NonZeroUsize>,
  /// Multiplier applied to available processors (`parallelism-factor`).
  pub parallelism_factor: Option<ParallelismFactor>,
  /// Maximum number of threads (`parallelism-max`).
  pub parallelism_max: Option<NonZeroUsize>,
}

impl ForkJoinExecutorConfig {
  /// Creates an empty configuration whose fields all inherit defaults.
  #[must_use]
  pub const fn new() -> Self {
    Self { parallelism_min: None, parallelism_factor: None, parallelism_max: None }
  }

  /// Sets `parallelism-min`.
  #[must_use]
  pub const fn with_parallelism_min(mut self, min: NonZeroUsize) -> Self {
    self.parallelism_min = Some(min);
    self
  }

  /// Sets `parallelism-factor`.
  #[must_use]
  pub const fn with_parallelism_factor(mut self, factor: ParallelismFactor) -> Self {
    self.parallelism_factor = Some(factor);
    self
  }

  /// Sets `parallelism-max`.
  #[must_use]
  pub const fn with_parallelism_max(mut self, max: NonZeroUsize) -> Self {
    self.parallelism_max = Some(max);
    self
  }

  /// Fills unset fields from `fallback`, matching `Config.withFallback`.
  #[must_use]
  pub const fn with_fallback(self, fallback: Self) -> Self {
    Self {
      parallelism_min: match self.parallelism_min {
        | Some(v) => Some(v),
        | None => fallback.parallelism_min,
      },
      parallelism_factor: match self.parallelism_factor {
        | Some(v) => Some(v),
        | None => fallback.parallelism_factor,
      },
      parallelism_max: match self.parallelism_max {
        | Some(v) => Some(v),
        | None => fallback.parallelism_max,
      },
    }
  }
}
