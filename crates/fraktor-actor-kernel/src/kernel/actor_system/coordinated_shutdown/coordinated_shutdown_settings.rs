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

//! The typed settings of `pekko.coordinated-shutdown`.

use core::time::Duration;

use crate::kernel::setup::Setup;

#[cfg(test)]
#[path = "coordinated_shutdown_settings_test.rs"]
mod tests;

/// The values of `pekko.coordinated-shutdown` the system reads.
///
/// Mirrors the `pekko.coordinated-shutdown` section of `reference.conf`
/// (`actor/src/main/resources/reference.conf:1297-1451`). The port has no
/// configuration layer, so the values are placed in the system's setup,
/// where the `std` `ActorSystem::close` reads them. A system created without them uses
/// [`defaults`](Self::defaults).
///
/// Only `close-actor-system-timeout` is held so far.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoordinatedShutdownSettings {
  close_actor_system_timeout: Duration,
}

impl Setup for CoordinatedShutdownSettings {}

impl Default for CoordinatedShutdownSettings {
  fn default() -> Self {
    Self::defaults()
  }
}

impl CoordinatedShutdownSettings {
  /// Returns the settings `reference.conf` describes: a
  /// `close-actor-system-timeout` of 60 seconds (`reference.conf:1309`).
  pub fn defaults() -> Self {
    Self { close_actor_system_timeout: Duration::from_secs(60) }
  }

  /// Returns these settings with `timeout` as the
  /// `close-actor-system-timeout`.
  ///
  /// Mirrors `pekko.coordinated-shutdown.close-actor-system-timeout`
  /// (`reference.conf:1305-1309`): how long `ActorSystem::close` waits for
  /// the system to end.
  #[must_use]
  pub fn with_close_actor_system_timeout(mut self, timeout: Duration) -> Self {
    self.close_actor_system_timeout = timeout;
    self
  }

  /// Returns how long `ActorSystem::close` waits for the system to end.
  pub fn close_actor_system_timeout(&self) -> Duration {
    self.close_actor_system_timeout
  }
}
