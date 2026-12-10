// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The operations a classic actor system gains from the adapter.

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem as ClassicActorSystem, ActorCreationError};

use crate::{
  actor_ref::ActorRef, adapter::PropsAdapter, behavior::Behavior, internal::adapter::ClassicRef, props::Props,
};

/// Spawns typed actors in a classic actor system.
///
/// Mirrors `ClassicActorSystemOps` of Pekko's adapter package
/// (`package.scala:48-82`). A typed actor started this way is a child of
/// the user guardian, its behavior stops on any failure, as
/// `Behaviors.supervise(behavior).onFailure(SupervisorStrategy.stop)` makes
/// it, and it takes a message of type `T` that a classic actor sends it as
/// it is, which is why `T` must be `Clone + Sync` (see
/// [`PropsAdapter::props`]).
///
/// Pekko's `toTyped`, which returns the typed view of the classic system,
/// is not provided yet: the typed system owns its classic system, so one
/// cannot be made for a classic system without changing who owns it (#2271).
pub trait ClassicActorSystemOps {
  /// Spawns `behavior` as a child of the user guardian, under a name the
  /// system generates.
  ///
  /// Mirrors `ClassicActorSystemOps.spawnAnonymous(behavior, props)`.
  ///
  /// # Panics
  ///
  /// Panics once the system has terminated, or when the system refuses
  /// `props`, as Pekko throws.
  fn spawn_anonymous<T: Clone + Send + Sync + 'static>(&mut self, behavior: Behavior<T>, props: &Props) -> ActorRef<T>;

  /// Spawns `behavior` as a child of the user guardian named `name`.
  ///
  /// Mirrors `ClassicActorSystemOps.spawn(behavior, name, props)`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the system refuses the actor, as
  /// Pekko throws: the name is invalid or taken, the system is stopping, or
  /// `props` are not configured.
  fn spawn<T: Clone + Send + Sync + 'static>(
    &mut self,
    behavior: Behavior<T>,
    name: &str,
    props: &Props,
  ) -> Result<ActorRef<T>, ActorCreationError>;
}

impl ClassicActorSystemOps for ClassicActorSystem {
  fn spawn_anonymous<T: Clone + Send + Sync + 'static>(&mut self, behavior: Behavior<T>, props: &Props) -> ActorRef<T> {
    let child = self.actor_of(PropsAdapter::props(behavior, props));
    let no_sender = child.no_sender();
    ActorRef::new(Arc::new(ClassicRef::new(child, no_sender)))
  }

  fn spawn<T: Clone + Send + Sync + 'static>(
    &mut self,
    behavior: Behavior<T>,
    name: &str,
    props: &Props,
  ) -> Result<ActorRef<T>, ActorCreationError> {
    let child = self.try_actor_of(PropsAdapter::props(behavior, props), Some(name))?;
    let no_sender = child.no_sender();
    Ok(ActorRef::new(Arc::new(ClassicRef::new(child, no_sender))))
  }
}
