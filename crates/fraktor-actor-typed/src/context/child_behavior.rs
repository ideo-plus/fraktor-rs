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

//! A child behavior whose message type is erased.

use alloc::sync::Arc;
use core::{any::Any, fmt};

use crate::behavior::Behavior;

/// The behavior of a child to spawn, with its message type erased.
///
/// [`ActorContext::spawn_child`](crate::context::ActorContext::spawn_child)
/// takes the child behavior in this form, so that the context stays object
/// safe. Pekko passes a `Behavior[U]` to `spawn` and erases `U` on the JVM; a
/// context that runs the child takes the typed behavior back with
/// [`Self::downcast`].
///
/// Two child behaviors are equal when they are the same behavior, as Pekko
/// compares behaviors by reference (`Effect.Spawned.equals`).
pub struct ChildBehavior {
  behavior: Arc<dyn Any + Send + Sync>,
  same_instance: fn(&dyn Any, &dyn Any) -> bool,
  describe: fn(&dyn Any, &mut fmt::Formatter<'_>) -> fmt::Result,
}

impl ChildBehavior {
  /// Erases the message type of `behavior`.
  pub fn new<U: 'static>(behavior: Behavior<U>) -> Self {
    Self { behavior: Arc::new(behavior), same_instance: same_instance::<U>, describe: describe::<U> }
  }

  /// Returns the behavior, when its messages are of type `U`.
  pub fn downcast<U: 'static>(&self) -> Option<Behavior<U>> {
    self.behavior.downcast_ref::<Behavior<U>>().cloned()
  }
}

fn same_instance<U: 'static>(left: &dyn Any, right: &dyn Any) -> bool {
  match (left.downcast_ref::<Behavior<U>>(), right.downcast_ref::<Behavior<U>>()) {
    | (Some(left), Some(right)) => left.is_instance(right),
    | _ => false,
  }
}

fn describe<U: 'static>(behavior: &dyn Any, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
  match behavior.downcast_ref::<Behavior<U>>() {
    | Some(behavior) => fmt::Debug::fmt(behavior, formatter),
    | None => formatter.write_str("ChildBehavior"),
  }
}

impl Clone for ChildBehavior {
  fn clone(&self) -> Self {
    Self { behavior: self.behavior.clone(), same_instance: self.same_instance, describe: self.describe }
  }
}

impl PartialEq for ChildBehavior {
  fn eq(&self, other: &Self) -> bool {
    (self.same_instance)(self.behavior.as_ref(), other.behavior.as_ref())
  }
}

impl Eq for ChildBehavior {}

impl fmt::Debug for ChildBehavior {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    (self.describe)(self.behavior.as_ref(), formatter)
  }
}
