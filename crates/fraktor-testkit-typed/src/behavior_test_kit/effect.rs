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
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What a behavior did through its context, as a test kit records it.

use std::convert::Infallible;

use fraktor_actor_typed::actor_ref::ActorRef;

use crate::behavior_test_kit::{spawned::Spawned, spawned_anonymous::SpawnedAnonymous};

/// Something observable a behavior did through its context, which a
/// [`BehaviorTestKit`](crate::behavior_test_kit::BehaviorTestKit) records for
/// the test to check in order.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.Effect`. `T` is the message
/// type of the behavior, which [`Effect::WatchedWith`] carries. The effects of
/// message adapters, asks, timers and receive timeouts come with the context
/// operations that cause them (#1334, #1335).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Effect<T> {
  /// The behavior did nothing observable.
  ///
  /// Mirrors `Effect.NoEffects`, which a test expects in place of an effect
  /// when none was recorded.
  NoEffects,
  /// The behavior spawned a named child.
  ///
  /// Mirrors `Effect.Spawned`.
  Spawned(Spawned),
  /// The behavior spawned a child under a generated name.
  ///
  /// Mirrors `Effect.SpawnedAnonymous`.
  SpawnedAnonymous(SpawnedAnonymous),
  /// The behavior stopped the child of this name.
  ///
  /// Mirrors `Effect.Stopped`.
  Stopped(String),
  /// The behavior started watching the actor.
  ///
  /// Mirrors `Effect.Watched`.
  Watched(ActorRef<Infallible>),
  /// The behavior stopped watching the actor.
  ///
  /// Mirrors `Effect.Unwatched`.
  Unwatched(ActorRef<Infallible>),
  /// The behavior started watching the actor, to be sent the message when it
  /// stops.
  ///
  /// Mirrors `Effect.WatchedWith`.
  WatchedWith(ActorRef<Infallible>, T),
}

impl<T> Effect<T> {
  /// Returns this effect with the message it carries mapped by `map`.
  pub(crate) fn map_message<U>(self, map: impl FnOnce(T) -> U) -> Effect<U> {
    match self {
      | Self::NoEffects => Effect::NoEffects,
      | Self::Spawned(spawned) => Effect::Spawned(spawned),
      | Self::SpawnedAnonymous(spawned) => Effect::SpawnedAnonymous(spawned),
      | Self::Stopped(name) => Effect::Stopped(name),
      | Self::Watched(other) => Effect::Watched(other),
      | Self::Unwatched(other) => Effect::Unwatched(other),
      | Self::WatchedWith(other, message) => Effect::WatchedWith(other, map(message)),
    }
  }
}
