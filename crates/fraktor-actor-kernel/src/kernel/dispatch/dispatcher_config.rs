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

//! One dispatcher definition.

use alloc::string::String;

use fraktor_actor_port::DispatcherExecutorConfig;

use crate::kernel::dispatch::DispatcherExecutorSettings;
use crate::kernel::dispatch::DispatcherKind;
use crate::kernel::dispatch::Throughput;

/// One dispatcher definition, built in code (no config file).
///
/// Mirrors one entry of the `pekko.actor.dispatchers` configuration in
/// `org.apache.pekko.dispatch.Dispatchers`, with the configurator class
/// name replaced by the [`DispatcherKind`] enum and optional executor
/// parameters in [`DispatcherExecutorSettings`].
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct DispatcherConfig {
  /// The id actors name through `Props::with_dispatcher`.
  pub id: String,
  /// The kind of dispatcher the id stands for.
  pub kind: DispatcherKind,
  /// Optional executor sizing parameters and throughput override.
  pub executor: DispatcherExecutorSettings,
}

impl DispatcherConfig {
  /// Creates a dispatcher definition with default (inherited) executor
  /// parameters and throughput.
  #[must_use]
  pub fn new(id: impl Into<String>, kind: DispatcherKind) -> Self {
    Self { id: id.into(), kind, executor: DispatcherExecutorSettings::new() }
  }

  /// Sets the executor parameters and throughput for this dispatcher.
  #[must_use]
  pub const fn with_executor_settings(mut self, settings: DispatcherExecutorSettings) -> Self {
    self.executor = settings;
    self
  }

  /// Sets the executor kind and sizing parameters for this dispatcher.
  #[must_use]
  pub const fn with_executor(mut self, executor: DispatcherExecutorConfig) -> Self {
    self.executor = self.executor.with_executor(executor);
    self
  }

  /// Sets the throughput override for this dispatcher.
  #[must_use]
  pub const fn with_throughput(mut self, throughput: Throughput) -> Self {
    self.executor = self.executor.with_throughput(throughput);
    self
  }
}

impl Default for DispatcherConfig {
  fn default() -> Self {
    Self { id: String::new(), kind: DispatcherKind::Default, executor: DispatcherExecutorSettings::new() }
  }
}
