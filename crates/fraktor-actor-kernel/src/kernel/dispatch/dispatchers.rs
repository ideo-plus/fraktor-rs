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

//! The table of dispatcher definitions a system verifies against.

use alloc::string::{String, ToString};
use alloc::vec::Vec;

use fraktor_actor_port::DispatcherExecutorFactory;

use crate::kernel::actor::setup::Setup;
use crate::kernel::dispatch::DispatcherConfig;
use crate::kernel::dispatch::DispatcherExecutorRegistration;
use crate::kernel::dispatch::DispatcherKind;
use crate::kernel::dispatch::Throughput;
use crate::kernel::sync::Arc;

/// The id of the dispatcher Pekko uses when none is named.
///
/// Mirrors `Dispatchers.DefaultDispatcherId`.
pub const DEFAULT_DISPATCHER_ID: &str = "pekko.actor.default-dispatcher";

/// The id of Pekko's built-in internal dispatcher (`Dispatchers.scala:77`,
/// `reference.conf:643-653`).
pub const INTERNAL_DISPATCHER_ID: &str = "pekko.actor.internal-dispatcher";

/// The id of Pekko's built-in default blocking I/O dispatcher
/// (`Dispatchers.scala:71`, `reference.conf:655-676`).
pub const DEFAULT_BLOCKING_IO_DISPATCHER_ID: &str = "pekko.actor.default-blocking-io-dispatcher";

/// The table of dispatcher ids a system knows, with the default id.
///
/// Mirrors `org.apache.pekko.dispatch.Dispatchers`: the lookup side
/// only. Registering a definition makes its id known; the default id
/// is always known. The table travels into a system through
/// [`ActorSystemSetup`](crate::kernel::actor::setup::ActorSystemSetup), as a
/// `Setup`, and stage 5 of #234 extends this same type with aliases
/// and execution instead of replacing it.
///
/// A dispatcher that a [`DispatchSettings`](crate::kernel::actor::dispatch_settings::DispatchSettings)
/// defines also counts as configured for verification, because the
/// ported tests define their dispatchers that way; its kind reads as
/// not balancing, as only this table records kinds.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Dispatchers {
  configs: Vec<DispatcherConfig>,
  default_id: String,
  executors: Vec<DispatcherExecutorRegistration>,
}

impl Dispatchers {
  /// Creates a table holding `configs` plus the default dispatcher.
  pub fn new(configs: Vec<DispatcherConfig>) -> Self {
    Self { configs, default_id: DEFAULT_DISPATCHER_ID.to_string(), executors: Vec::new() }
  }

  /// Registers how a system makes the executor of the dispatcher `id`, a
  /// pool its mailboxes run on, taking at most `throughput` messages per
  /// run. The executor is made when the system starts, with its threads
  /// named `<system name>-<id>`.
  ///
  /// Mirrors `Dispatchers.registerConfigurator`. A system whose dispatchers
  /// have executors needs `DispatcherPrerequisites` in its setup.
  ///
  /// # Panics
  ///
  /// Panics when `id` is empty: an actor that names the empty id runs on the
  /// default dispatcher, so the registration could never be selected.
  #[must_use]
  pub fn with_executor(self, id: &str, factory: Arc<dyn DispatcherExecutorFactory>, throughput: Throughput) -> Self {
    self.with_registration(DispatcherExecutorRegistration { id: id.to_string(), factory, throughput, pinned: false })
  }

  /// Registers the dispatcher `id` as a pinned dispatcher: each of its
  /// actors runs on an executor of its own, which `factory` makes with one
  /// thread, and a run takes every message it finds.
  ///
  /// Mirrors Pekko's `PinnedDispatcher`, whose throughput is
  /// `Int.MaxValue`.
  ///
  /// # Panics
  ///
  /// Panics when `id` is the default dispatcher's: the system's own actors
  /// run on it and do not run pinned yet (#256). Panics when `id` is empty,
  /// as [`with_executor`](Self::with_executor) does.
  #[must_use]
  pub fn with_pinned(self, id: &str, factory: Arc<dyn DispatcherExecutorFactory>) -> Self {
    assert!(id != self.default_id, "the default dispatcher [{id}] cannot be pinned");
    let throughput = Throughput::new(u32::MAX);
    self.with_registration(DispatcherExecutorRegistration { id: id.to_string(), factory, throughput, pinned: true })
  }

  fn with_registration(mut self, registration: DispatcherExecutorRegistration) -> Self {
    assert!(!registration.id.is_empty(), "a dispatcher's executor needs a non-empty dispatcher id");
    if registration.id != self.default_id {
      match self.configs.iter_mut().find(|config| config.id == registration.id) {
        // The kind follows the registration: a pinned one makes the
        // dispatcher pinned, and a shared one turns a pinned dispatcher into
        // a pool. Any other kind it had stays, as a balancing one.
        | Some(config) if registration.pinned => config.kind = DispatcherKind::Pinned,
        | Some(config) if config.kind == DispatcherKind::Pinned => config.kind = DispatcherKind::ForkJoin,
        | Some(_) => {},
        | None => {
          let kind = if registration.pinned { DispatcherKind::Pinned } else { DispatcherKind::ForkJoin };
          self.configs.push(DispatcherConfig { id: registration.id.clone(), kind });
        },
      }
    }
    self.executors.retain(|existing| existing.id != registration.id);
    self.executors.push(registration);
    self
  }

  /// Returns how the system makes the executor of each dispatcher that has
  /// one.
  pub(crate) fn executor_registrations(&self) -> &[DispatcherExecutorRegistration] {
    &self.executors
  }

  /// Returns the table with only the default dispatcher.
  pub fn with_defaults() -> Self {
    Self::new(Vec::new())
  }

  /// Returns whether `id` names a dispatcher in this table or one of Pekko's
  /// built-in dispatchers (`default-dispatcher`, `internal-dispatcher`,
  /// `default-blocking-io-dispatcher`).
  ///
  /// Mirrors `Dispatchers.hasDispatcher`.
  pub fn has_dispatcher(&self, id: &str) -> bool {
    id == self.default_id
      || id == INTERNAL_DISPATCHER_ID
      || id == DEFAULT_BLOCKING_IO_DISPATCHER_ID
      || self.configs.iter().any(|config| config.id == id)
  }

  /// Returns the kind of the dispatcher `id` names, when known.
  pub fn kind_of(&self, id: &str) -> Option<DispatcherKind> {
    if id == self.default_id {
      return Some(DispatcherKind::Default);
    }
    if let Some(config) = self.configs.iter().find(|config| config.id == id) {
      return Some(config.kind);
    }
    if id == INTERNAL_DISPATCHER_ID || id == DEFAULT_BLOCKING_IO_DISPATCHER_ID {
      return Some(DispatcherKind::ForkJoin);
    }
    None
  }

  /// Returns the id of the default dispatcher.
  pub fn default_id(&self) -> &str {
    &self.default_id
  }
}

impl Default for Dispatchers {
  fn default() -> Self {
    Self::with_defaults()
  }
}

impl Setup for Dispatchers {}
