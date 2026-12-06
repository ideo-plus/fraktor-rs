// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The typed actor system.

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::{
  actor::ActorCreationError,
  actor_path::ActorPath,
  actor_system::{ActorSystem as ClassicActorSystem, TerminationFuture},
  executor::ShardBoundary,
  setup::ActorSystemSetup,
};

use crate::{
  actor_ref::ActorRef,
  adapter::{ActorAdapter, ClassicRef},
  behavior::Behavior,
};

/// An actor system whose user guardian runs a typed behavior.
///
/// Mirrors `org.apache.pekko.actor.typed.ActorSystem` as
/// `ActorSystemAdapter` implements it: a kernel system created around the
/// guardian, which is the actor the system's own reference sends to. The
/// system ends once the guardian stops.
pub struct ActorSystem<T: 'static> {
  classic: ClassicActorSystem,
  guardian: ActorRef<T>,
}

impl<T: Send + 'static> ActorSystem<T> {
  /// Creates a system named `name`, on `boundary`, whose user guardian runs
  /// `guardian_behavior`.
  ///
  /// Mirrors `ActorSystem(guardianBehavior, name)`.
  ///
  /// # Panics
  ///
  /// Panics when `name` is not a valid system name, as the kernel's
  /// constructor does.
  pub fn new(guardian_behavior: Behavior<T>, name: &str, boundary: Arc<dyn ShardBoundary>) -> Self {
    let classic = ClassicActorSystem::with_guardian(
      name,
      boundary,
      ActorSystemSetup::empty(),
      ActorAdapter::props(guardian_behavior),
    );
    let guardian = ActorRef::new(Arc::new(ClassicRef::new(classic.guardian(), classic.dead_letters())));
    Self { classic, guardian }
  }

  /// Sends `message` to the user guardian.
  ///
  /// Mirrors `ActorSystem.tell`: the system is the reference of its guardian.
  pub fn tell(&self, message: T) {
    self.guardian.tell(message);
  }

  /// Returns the reference of the user guardian.
  pub fn guardian(&self) -> &ActorRef<T> {
    &self.guardian
  }

  /// Returns the path of the user guardian.
  ///
  /// Mirrors `ActorSystem.path`.
  pub fn path(&self) -> &ActorPath {
    self.guardian.path()
  }

  /// Returns the name of the system.
  pub fn name(&self) -> &str {
    self.classic.name()
  }

  /// Starts an actor below `/system` named `name` that runs `behavior`.
  ///
  /// Mirrors `ActorSystem.systemActorOf`, which libraries and the test kit
  /// use for the actors they own, such as a test probe.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the kernel refuses the actor, as
  /// Pekko throws: the name is invalid or taken, or the system is stopping.
  pub fn system_actor_of<U: Send + 'static>(
    &self,
    behavior: Behavior<U>,
    name: &str,
  ) -> Result<ActorRef<U>, ActorCreationError> {
    let system = self.classic.downgrade();
    let actor = system.system_actor_of(ActorAdapter::props(behavior), name)?;
    Ok(ActorRef::new(Arc::new(ClassicRef::new(actor, system.dead_letters()))))
  }

  /// Asks the system to terminate, and returns the future that completes
  /// once it has.
  ///
  /// Mirrors `ActorSystem.terminate`.
  pub fn terminate(&mut self) -> TerminationFuture {
    self.classic.terminate()
  }

  /// Returns the future that completes once the system has terminated.
  ///
  /// Mirrors `ActorSystem.whenTerminated`.
  pub fn when_terminated(&self) -> TerminationFuture {
    self.classic.when_terminated()
  }

  /// Returns the kernel system behind this one.
  ///
  /// Mirrors `ActorSystemAdapter.toClassic`.
  pub fn classic(&self) -> &ClassicActorSystem {
    &self.classic
  }
}
