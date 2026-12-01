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

//! The setting that decides whether a fatal failure exits the process.

use crate::kernel::setup::Setup;

/// Decides what a system does when a fatal failure escapes a supervisor.
///
/// Mirrors `pekko.jvm-exit-on-fatal-error` (`reference.conf:90`) and the
/// uncaught exception handler that reads it (`ActorSystem.scala:875-896`).
/// With the setting `true` (`on`, the default) a fatal failure ends the
/// process, as Pekko calls `System.exit(-1)`; with `false` (`off`) it only
/// terminates the actor system, as Pekko calls `terminate()`.
///
/// The setting places in the system's setup, where
/// [`ActorSystem::with_setup`](crate::kernel::actor_system::ActorSystem::with_setup)
/// reads it once at construction and
/// [`ActorSystem::exit_on_fatal_error`](crate::kernel::actor_system::ActorSystem::exit_on_fatal_error)
/// reports it afterwards.
///
/// The default `on` has an observable effect only where a fatal failure can
/// reach the boundary: a system whose boundary returns no failure catcher (a
/// `no_std` boundary or a custom boundary), or a panic that escapes while the
/// executor is lent out. On the standard library boundary a normal actor
/// panic is caught by the `UnwindCatcher` and supervised, and an
/// out-of-memory error is handled by `panic = "abort"`, so the default cannot
/// fire there. This asymmetry is an environment difference, not a departure
/// from Pekko's default value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FatalErrorSettings {
  exit_on_fatal_error: bool,
}

impl Setup for FatalErrorSettings {}

impl Default for FatalErrorSettings {
  fn default() -> Self {
    Self::defaults()
  }
}

impl FatalErrorSettings {
  /// Returns the settings Pekko's default describes: `jvm-exit-on-fatal-error = on`.
  pub const fn defaults() -> Self {
    Self { exit_on_fatal_error: true }
  }

  /// Creates the settings with `exit_on_fatal_error`, where `true` is `on`.
  pub const fn new(exit_on_fatal_error: bool) -> Self {
    Self { exit_on_fatal_error }
  }

  /// Returns whether a fatal failure should exit the process.
  pub const fn exit_on_fatal_error(&self) -> bool {
    self.exit_on_fatal_error
  }
}
