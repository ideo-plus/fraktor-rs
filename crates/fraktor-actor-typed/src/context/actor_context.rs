// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The context of a typed actor.

use crate::{actor_ref::ActorRef, behavior::Behavior};

/// What a behavior can ask of the actor that runs it.
///
/// Mirrors `org.apache.pekko.actor.typed.scaladsl.ActorContext` (and
/// `TypedActorContext`). Pekko has a Scala and a Java view of the context;
/// fraktor has one. The actor that runs the behavior provides the context: the
/// kernel-backed actor in a running system, and the stubbed context of the
/// test kit in a synchronous test.
pub trait ActorContext<T: 'static> {
  /// Returns the reference of the actor that runs the behavior.
  ///
  /// Mirrors `ActorContext.self`.
  fn self_ref(&self) -> ActorRef<T>;

  /// Returns the behavior the actor runs now.
  ///
  /// Mirrors `ActorContextImpl.currentBehavior`; a stash that unstashes with
  /// `same` continues with it.
  fn current_behavior(&self) -> Behavior<T>;

  /// Records that the behavior left `message` unhandled.
  ///
  /// Mirrors `ActorContextImpl.onUnhandled`.
  fn on_unhandled(&mut self, message: T);

  /// Sends `message`, which the actor will not handle, to the dead letters of
  /// its system.
  ///
  /// Mirrors sending a `DeadLetter` to `system.deadLetters`, as a stash does
  /// with the rest of its messages when the behavior stops while unstashing.
  fn send_to_dead_letters(&mut self, message: T);
}
