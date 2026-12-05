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

//! The actor debug settings of an actor system.

/// The values under `pekko.actor.debug` that an actor system reads.
///
/// Mirrors the actor debug flags of Pekko's `ActorSystem.Settings`
/// (`pekko.actor.debug.lifecycle` and `pekko.actor.debug.event-stream` in
/// `reference.conf`). The port has no
/// configuration layer for them, so the values are handed in as a typed
/// setup value and placed in the system's setup, where
/// [`ActorSystem::with_setup`](crate::kernel::actor_system::ActorSystem::with_setup)
/// reads them before any actor starts.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DebugSettings {
  lifecycle: bool,
  event_stream: bool,
}

impl crate::kernel::setup::Setup for DebugSettings {}

impl DebugSettings {
  /// Returns the settings Pekko's `reference.conf` gives by default:
  /// `pekko.actor.debug.lifecycle = off` and
  /// `pekko.actor.debug.event-stream = off`.
  pub const fn defaults() -> Self {
    Self { lifecycle: false, event_stream: false }
  }

  /// Returns a copy of these settings with `pekko.actor.debug.lifecycle`
  /// set to `enabled`.
  #[must_use]
  pub const fn with_lifecycle(mut self, enabled: bool) -> Self {
    self.lifecycle = enabled;
    self
  }

  /// Returns whether `pekko.actor.debug.lifecycle` is enabled.
  pub const fn lifecycle(&self) -> bool {
    self.lifecycle
  }

  /// Returns a copy of these settings with `pekko.actor.debug.event-stream`
  /// set to `enabled`.
  ///
  /// The system reads it when it builds its event stream, as Pekko's
  /// `new EventStream(this, DebugEventStream)` does: with the flag on, the
  /// stream publishes a debug event for each subscription, each removal, and
  /// each watch and unwatch of its unsubscriber.
  #[must_use]
  pub const fn with_event_stream(mut self, enabled: bool) -> Self {
    self.event_stream = enabled;
    self
  }

  /// Returns whether `pekko.actor.debug.event-stream` is enabled.
  pub const fn event_stream(&self) -> bool {
    self.event_stream
  }
}
