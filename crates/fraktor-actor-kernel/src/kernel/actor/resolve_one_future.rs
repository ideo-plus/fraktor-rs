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

//! Waiting for the [`ActorRef`] resolved by [`ActorSelection::resolve_one`].

use core::time::Duration;

use crate::kernel::actor::ActorIdentity;
use crate::kernel::actor::ActorNotFound;
use crate::kernel::actor::ActorSelection;
use crate::kernel::actor::Identify;
use crate::kernel::actor_path::ActorPath;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::pattern::AskFuture;
use crate::kernel::timeout::Timeout;

/// The pending result of [`ActorSelection::resolve_one`].
///
/// Mirrors the `Future[ActorRef]` returned by
/// `org.apache.pekko.actor.ActorSelection.resolveOne`: sends `Identify(None)`
/// through `ask_with_timeout`, resolves `ActorIdentity(_, Some(ref))` to
/// `Ok(ref)`, and maps a negative identity, unexpected reply, or timeout to
/// [`ActorNotFound`].
#[derive(Debug)]
pub struct ResolveOneFuture {
  ask: AskFuture,
  path: ActorPath,
}

impl ResolveOneFuture {
  /// Returns whether the underlying identification ask has completed.
  #[must_use]
  pub fn is_completed(&self) -> bool {
    self.ask.is_completed()
  }

  /// Waits up to `max` for the resolved [`ActorRef`].
  ///
  /// Returns `Err(ActorNotFound)` when no actor matches, the reply is not a
  /// positive [`ActorIdentity`], the resolve timeout expires, or `max` elapses.
  pub fn try_await_result(&self, max: Duration) -> Result<ActorRef, ActorNotFound> {
    match self.ask.try_await_result(max) {
      | Ok(reply) => reply
        .downcast_ref::<ActorIdentity>()
        .and_then(|identity| identity.actor_ref().cloned())
        .ok_or_else(|| ActorNotFound::new(self.path.clone())),
      | Err(_) => Err(ActorNotFound::new(self.path.clone())),
    }
  }
}

impl ActorSelection {
  /// Resolves a single [`ActorRef`] matching this selection within `timeout`.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorSelection.resolveOne`: sends
  /// `Identify(None)` via [`ActorSelection::ask_with_timeout`] and returns a
  /// [`ResolveOneFuture`] that yields the identified actor or
  /// [`ActorNotFound`].
  #[must_use]
  pub fn resolve_one(&self, timeout: Timeout) -> ResolveOneFuture {
    let ask = self.ask_with_timeout(Identify::new(Option::<()>::None), timeout);
    ResolveOneFuture { ask, path: self.path() }
  }
}
