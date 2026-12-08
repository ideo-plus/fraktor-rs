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

//! A finite, non-negative parallelism multiplier for scaling a thread pool.

/// Parallelism multiplier for scaling a dispatcher's thread pool by available
/// processors (`parallelism-factor`, `core-pool-size-factor`,
/// `max-pool-size-factor` in Pekko `reference.conf`).
///
/// Stored as canonical IEEE-754 bits so configuration values remain `Eq`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ParallelismFactor(u64);

impl ParallelismFactor {
  /// Creates a factor from a finite, non-negative floating-point value.
  ///
  /// # Panics
  ///
  /// Panics when `factor` is NaN, infinite, or negative.
  #[must_use]
  pub fn new(factor: f64) -> Self {
    Self::try_new(factor).expect("parallelism factor must be finite and non-negative")
  }

  /// Returns `Some` when `factor` is finite and non-negative, or `None`
  /// otherwise. Canonicalizes `-0.0` to `0.0`.
  #[must_use]
  pub fn try_new(factor: f64) -> Option<Self> {
    if !factor.is_finite() || factor < 0.0 {
      return None;
    }
    let normalized = if factor == 0.0 { 0.0 } else { factor };
    Some(Self(normalized.to_bits()))
  }

  /// Returns the multiplier as an `f64`.
  #[must_use]
  pub fn get(self) -> f64 {
    f64::from_bits(self.0)
  }
}
