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

//! The entries of an actor system that reach its guardians: the actors of
//! `/system`.

use crate::kernel::actor::ActorCreationError;
use crate::kernel::actor::InvalidActorNameException;
use crate::kernel::actor::Props;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::actor_name_arg::ActorNameArg;
use crate::kernel::actor_system::actor_system_value::ActorSystem;
use crate::kernel::executor::Executor;

impl ActorSystem {
  /// Starts a named actor below `/system` and returns a handle to it.
  ///
  /// Mirrors `ExtendedActorSystem.systemActorOf(props, name)`
  /// (`ActorSystem.scala:778`, `:941-942`), which attaches a child to the
  /// system guardian. Libraries and the typed layer use it for the actors
  /// they own, such as a test probe or a receptionist; applications use
  /// [`actor_of`](Self::actor_of). The actor ends after every actor below
  /// `/user` when the system terminates, and the system guardian supervises
  /// it with the default strategy.
  ///
  /// The name is taken as in [`actor_of_named`](Self::actor_of_named):
  /// `None` stands for Pekko's `null` name and is refused.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`]
  /// when the name is invalid or taken below `/system`, once the system
  /// guardian has begun to stop or the system has terminated, or when the
  /// configuration is refused. While `/system` waits for its termination
  /// hooks it still takes actors, as Pekko's system guardian does until it
  /// stops itself.
  pub fn system_actor_of<'name>(
    &mut self,
    props: Props,
    name: impl ActorNameArg<'name>,
  ) -> Result<ActorRef, ActorCreationError> {
    match name.into_option() {
      | Some(name) => Executor::lend(&self.executor, |executor| executor.try_spawn_system_actor(props, name)),
      | None => Err(InvalidActorNameException::null_name().into()),
    }
  }
}
