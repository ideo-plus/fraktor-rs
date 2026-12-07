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

//! The effect of spawning a named child.

use std::convert::Infallible;

use fraktor_actor_typed::{actor_ref::ActorRef, behavior::Behavior, context::ChildBehavior};

/// A named child the behavior spawned.
///
/// Mirrors `Effect.Spawned`, without the props the typed context does not
/// take yet (#1337). Two of them are equal when they spawned the same
/// behavior under the same name; the reference of the child does not count,
/// as in Pekko.
#[derive(Clone, Debug)]
pub struct Spawned {
  behavior: ChildBehavior,
  child_name: String,
  child: Option<ActorRef<Infallible>>,
}

impl Spawned {
  /// Expects a child named `child_name` that runs `behavior`.
  ///
  /// Mirrors `Effect.Spawned(behavior, childName)`, which has no reference.
  #[must_use]
  pub fn new<U: Send + 'static>(behavior: Behavior<U>, child_name: &str) -> Self {
    Self { behavior: ChildBehavior::new(behavior), child_name: child_name.to_owned(), child: None }
  }

  /// Records that the child `child`, named `child_name`, runs `behavior`.
  pub(crate) fn of(behavior: ChildBehavior, child_name: &str, child: ActorRef<Infallible>) -> Self {
    Self { behavior, child_name: child_name.to_owned(), child: Some(child) }
  }

  /// Returns the behavior the child runs.
  #[must_use]
  pub fn behavior(&self) -> &ChildBehavior {
    &self.behavior
  }

  /// Returns the name of the child.
  #[must_use]
  pub fn child_name(&self) -> &str {
    &self.child_name
  }

  /// Returns the reference of the child, when the effect was recorded.
  ///
  /// Mirrors `Spawned.ref`, which is `null` in an expected effect.
  #[must_use]
  pub fn child_ref(&self) -> Option<&ActorRef<Infallible>> {
    self.child.as_ref()
  }
}

impl PartialEq for Spawned {
  fn eq(&self, other: &Self) -> bool {
    self.behavior == other.behavior && self.child_name == other.child_name
  }
}

impl Eq for Spawned {}
