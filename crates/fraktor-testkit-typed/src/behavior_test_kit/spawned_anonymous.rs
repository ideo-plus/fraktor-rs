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

//! The effect of spawning a child under a generated name.

use std::convert::Infallible;

use fraktor_actor_typed::{actor_ref::ActorRef, behavior::Behavior, context::ChildBehavior};

/// A child the behavior spawned under a generated name.
///
/// Mirrors `Effect.SpawnedAnonymous`, without the props the typed context
/// does not take yet (#1337). Two of them are equal when they spawned the
/// same behavior; the reference of the child does not count, as in Pekko.
#[derive(Clone, Debug)]
pub struct SpawnedAnonymous {
  behavior: ChildBehavior,
  child: Option<ActorRef<Infallible>>,
}

impl SpawnedAnonymous {
  /// Expects a child that runs `behavior`.
  ///
  /// Mirrors `Effect.SpawnedAnonymous(behavior)`, which has no reference.
  #[must_use]
  pub fn new<U: Send + 'static>(behavior: Behavior<U>) -> Self {
    Self { behavior: ChildBehavior::new(behavior), child: None }
  }

  /// Records that the child `child` runs `behavior`.
  pub(crate) fn of(behavior: ChildBehavior, child: ActorRef<Infallible>) -> Self {
    Self { behavior, child: Some(child) }
  }

  /// Returns the behavior the child runs.
  #[must_use]
  pub fn behavior(&self) -> &ChildBehavior {
    &self.behavior
  }

  /// Returns the reference of the child, when the effect was recorded.
  ///
  /// Mirrors `SpawnedAnonymous.ref`, which is `null` in an expected effect.
  #[must_use]
  pub fn child_ref(&self) -> Option<&ActorRef<Infallible>> {
    self.child.as_ref()
  }
}

impl PartialEq for SpawnedAnonymous {
  fn eq(&self, other: &Self) -> bool {
    self.behavior == other.behavior
  }
}

impl Eq for SpawnedAnonymous {}
