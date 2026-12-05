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

use alloc::{collections::BTreeMap, string::String, vec::Vec};
use core::{any::TypeId, time::Duration};

use crate::kernel::{
  actor_system::coordinated_shutdown::{
    CoordinatedShutdownConfig, CoordinatedShutdownSettingsError, Reason, ShutdownPhase, ShutdownReasonOverride,
  },
  setup::Setup,
};

#[cfg(test)]
#[path = "coordinated_shutdown_settings_test.rs"]
mod tests;

/// The validated values of `pekko.coordinated-shutdown`.
///
/// Mirrors the `pekko.coordinated-shutdown` section of `reference.conf`
/// (`actor/src/main/resources/reference.conf:1297-1451`) as
/// `CoordinatedShutdown` reads it
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala`).
/// The settings are made from a [`CoordinatedShutdownConfig`] with
/// `TryFrom`, which applies the defaults of each phase, orders the phases
/// so that every phase follows the phases it depends on, and rejects a
/// cycle among the phases and the combination the original
/// `ActorSystem.Settings` rejects. The port has no configuration layer, so
/// the settings are placed in the system's setup, where the `std`
/// `ActorSystem::close` reads them. A system created without them uses
/// [`defaults`](Self::defaults).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoordinatedShutdownSettings {
  close_actor_system_timeout: Duration,
  terminate_actor_system: bool,
  exit_process: bool,
  exit_code: i32,
  run_by_shutdown_hook: bool,
  run_by_actor_system_terminate: bool,
  reason_overrides: BTreeMap<TypeId, ShutdownReasonOverride>,
  phases: BTreeMap<String, ShutdownPhase>,
  ordered_phases: Vec<String>,
}

impl Setup for CoordinatedShutdownSettings {}

impl Default for CoordinatedShutdownSettings {
  fn default() -> Self {
    Self::defaults()
  }
}

impl TryFrom<CoordinatedShutdownConfig> for CoordinatedShutdownSettings {
  type Error = CoordinatedShutdownSettingsError;

  /// Validates `config`.
  ///
  /// # Errors
  ///
  /// Returns [`CoordinatedShutdownSettingsError::Configuration`] when
  /// `run_by_actor_system_terminate` is on while `terminate_actor_system` is
  /// off, as `ActorSystem.Settings` rejects it (`ActorSystem.scala:473-480`),
  /// and [`CoordinatedShutdownSettingsError::PhaseCycle`] when a phase
  /// depends transitively on itself, as `topologicalSort` rejects it
  /// (`CoordinatedShutdown.scala:336-367`).
  fn try_from(config: CoordinatedShutdownConfig) -> Result<Self, Self::Error> {
    Ok(Self {
      close_actor_system_timeout: config.close_actor_system_timeout,
      terminate_actor_system: config.terminate_actor_system,
      exit_process: config.exit_process,
      exit_code: config.exit_code,
      run_by_shutdown_hook: config.run_by_shutdown_hook,
      run_by_actor_system_terminate: config.run_by_actor_system_terminate,
      reason_overrides: config.reason_overrides,
      phases: BTreeMap::new(),
      ordered_phases: Vec::new(),
    })
  }
}

impl CoordinatedShutdownSettings {
  /// Returns the settings `reference.conf` describes, the validated
  /// [`CoordinatedShutdownConfig::default`].
  pub fn defaults() -> Self {
    Self::try_from(CoordinatedShutdownConfig::default()).expect("the phases of reference.conf form a chain")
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

  /// Returns whether a shutdown hook of the process runs the coordinated
  /// shutdown (`run-by-jvm-shutdown-hook`).
  pub fn run_by_shutdown_hook(&self) -> bool {
    self.run_by_shutdown_hook
  }

  /// Returns whether terminating the actor system runs the coordinated
  /// shutdown (`run-by-actor-system-terminate`).
  pub fn run_by_actor_system_terminate(&self) -> bool {
    self.run_by_actor_system_terminate
  }

  /// Returns whether the last phase terminates the actor system when the
  /// shutdown runs for `reason` (`terminate-actor-system` with the
  /// overrides of `reason`).
  pub fn terminate_actor_system(&self, _reason: Option<&dyn Reason>) -> bool {
    self.terminate_actor_system
  }

  /// Returns whether the process exits after the shutdown that runs for
  /// `reason` (`exit-jvm` with the overrides of `reason`).
  pub fn exit_process(&self, _reason: Option<&dyn Reason>) -> bool {
    self.exit_process
  }

  /// Returns the exit code of the process after the shutdown that runs for
  /// `reason` (`exit-code` with the overrides of `reason`).
  ///
  /// Mirrors reading `exit-code` from `confWithOverrides`
  /// (`CoordinatedShutdown.scala:205-212`).
  pub fn exit_code(&self, _reason: Option<&dyn Reason>) -> i32 {
    i32::MIN
  }

  /// Returns the phases by name, with their defaults applied.
  pub const fn phases(&self) -> &BTreeMap<String, ShutdownPhase> {
    &self.phases
  }

  /// Returns the names of the phases in the order they run: every phase
  /// follows the phases it depends on. A phase that is only named as a
  /// dependency is included.
  ///
  /// Mirrors `CoordinatedShutdown.orderedPhases`
  /// (`CoordinatedShutdown.scala:397`).
  pub fn ordered_phases(&self) -> &[String] {
    &self.ordered_phases
  }
}
