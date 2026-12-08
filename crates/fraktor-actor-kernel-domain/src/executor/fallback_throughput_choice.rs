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

//! Pure decision for selecting a configured dispatcher's throughput source (#2025).

/// Outcome of deciding which throughput value applies to a configured
/// dispatcher (`appConfig.withFallback(defaultDispatcherConfig)`).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FallbackThroughputChoice {
  /// Use the throughput stored in the dispatcher's existing pool slot.
  ExistingPool,
  /// Use `u32::MAX`, matching Pekko's `PinnedDispatcher`.
  PinnedMax,
  /// Use the dispatcher's own configured throughput override.
  OwnThroughput,
  /// Inherit the default dispatcher's throughput.
  DefaultThroughput,
  /// Fall back to the manual dispatcher default (`MANUAL_THROUGHPUT`).
  ManualDefault,
}

impl FallbackThroughputChoice {
  /// Decides which throughput source applies to a configured dispatcher.
  ///
  /// - `has_existing_pool`: whether the dispatcher already has a pool slot.
  /// - `has_pinned`: whether the dispatcher resolves to a pinned factory.
  /// - `inherits_default`: whether the dispatcher kind inherits a shared pool.
  /// - `has_default_fallback`: whether the system has a default executor fallback.
  /// - `has_own_throughput`: whether the dispatcher specifies its own throughput.
  #[must_use]
  pub const fn decide(
    has_existing_pool: bool,
    has_pinned: bool,
    inherits_default: bool,
    has_default_fallback: bool,
    has_own_throughput: bool,
  ) -> Self {
    if has_existing_pool {
      Self::ExistingPool
    } else if has_pinned {
      Self::PinnedMax
    } else if inherits_default {
      if has_own_throughput {
        Self::OwnThroughput
      } else if has_default_fallback {
        Self::DefaultThroughput
      } else {
        Self::ManualDefault
      }
    } else {
      Self::ManualDefault
    }
  }
}
