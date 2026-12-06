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

use alloc::{boxed::Box, sync::Arc};
use core::{any::Any, fmt};

use fraktor_actor_kernel::kernel::{actor::Props, actor_ref::ActorRef as ClassicActorRef};

use crate::{
  adapter::{ActorAdapter, CarriedMessage},
  behavior::Behavior,
};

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
///
/// Only [`Self::new`] knows the child's message type, so it also keeps how
/// a context that runs the child in a system creates the child's actor and
/// sends it a message of the erased type.
pub struct ChildBehavior {
  behavior: Arc<dyn Any + Send + Sync>,
  same_instance: fn(&dyn Any, &dyn Any) -> bool,
  describe: fn(&dyn Any, &mut fmt::Formatter<'_>) -> fmt::Result,
  classic_props: fn(&dyn Any) -> Props,
  tell_classic: fn(&ClassicActorRef, Box<dyn Any + Send>, ClassicActorRef),
}

impl ChildBehavior {
  /// Erases the message type of `behavior`.
  pub fn new<U: Send + 'static>(behavior: Behavior<U>) -> Self {
    Self {
      behavior: Arc::new(behavior),
      same_instance: same_instance::<U>,
      describe: describe::<U>,
      classic_props: classic_props::<U>,
      tell_classic: tell_classic::<U>,
    }
  }

  /// Returns the behavior, when its messages are of type `U`.
  pub fn downcast<U: 'static>(&self) -> Option<Behavior<U>> {
    self.behavior.downcast_ref::<Behavior<U>>().cloned()
  }

  /// Returns the kernel recipe of the actor that runs this behavior.
  pub(crate) fn classic_props(&self) -> Props {
    (self.classic_props)(self.behavior.as_ref())
  }

  /// Returns how to send a message of the erased type to the actor that
  /// runs this behavior.
  pub(crate) fn tell_classic(&self) -> fn(&ClassicActorRef, Box<dyn Any + Send>, ClassicActorRef) {
    self.tell_classic
  }
}

fn classic_props<U: Send + 'static>(behavior: &dyn Any) -> Props {
  match behavior.downcast_ref::<Behavior<U>>() {
    | Some(behavior) => ActorAdapter::props(behavior.clone()),
    | None => unreachable!("a child behavior keeps the behavior it was created with"),
  }
}

fn tell_classic<U: Send + 'static>(target: &ClassicActorRef, message: Box<dyn Any + Send>, sender: ClassicActorRef) {
  match message.downcast::<U>() {
    | Ok(message) => target.tell(CarriedMessage::new(*message), sender),
    | Err(_) => unreachable!("the reference of a child is typed with the child's message type"),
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
    Self {
      behavior: self.behavior.clone(),
      same_instance: self.same_instance,
      describe: self.describe,
      classic_props: self.classic_props,
      tell_classic: self.tell_classic,
    }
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
