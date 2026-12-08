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

//! Pure decision for selecting a configured dispatcher's executor source (#2025).

/// Outcome of deciding how a configured dispatcher obtains its executor when
/// an actor mailbox is built.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FallbackExecutorChoice {
  /// Use the pool slot already created for this dispatcher.
  ExistingPool,
  /// Create a dedicated single-thread executor for a pinned dispatcher.
  Pinned,
  /// Lazily create a pool using this dispatcher's own executor parameters on
  /// the dedicated pool factory (bypassing a `BootstrapSetup` execution context).
  OwnConfigOnPoolFactory,
  /// Lazily create a pool using this dispatcher's own executor parameters on
  /// the default executor factory.
  OwnConfigOnDefaultFactory,
  /// Lazily create a pool inheriting the default executor factory as-is.
  DefaultFactory,
  /// Run without a background executor pool (manual or calling-thread).
  Manual,
}

impl FallbackExecutorChoice {
  /// Decides which executor source to use for a configured dispatcher.
  ///
  /// - `has_existing_pool`: whether the dispatcher already has a pool slot.
  /// - `has_pinned`: whether the dispatcher resolves to a pinned factory.
  /// - `inherits_default`: whether the dispatcher kind inherits a shared pool.
  /// - `has_default_fallback`: whether the system has a default executor fallback.
  /// - `has_own_executor`: whether the dispatcher specifies its own executor parameters.
  /// - `has_pool_factory`: whether a pool-capable factory is available separately
  ///   from a `BootstrapSetup` execution context.
  #[must_use]
  pub const fn decide(
    has_existing_pool: bool,
    has_pinned: bool,
    inherits_default: bool,
    has_default_fallback: bool,
    has_own_executor: bool,
    has_pool_factory: bool,
  ) -> Self {
    if has_existing_pool {
      Self::ExistingPool
    } else if has_pinned {
      Self::Pinned
    } else if inherits_default && has_default_fallback {
      if has_own_executor {
        if has_pool_factory {
          Self::OwnConfigOnPoolFactory
        } else {
          Self::OwnConfigOnDefaultFactory
        }
      } else {
        Self::DefaultFactory
      }
    } else {
      Self::Manual
    }
  }
}
