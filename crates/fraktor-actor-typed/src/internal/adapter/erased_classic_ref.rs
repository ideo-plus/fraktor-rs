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

//! A reference to a child of the kernel whose message type is erased.

use alloc::boxed::Box;
use core::any::Any;

use fraktor_actor_kernel::kernel::{actor::actor_path::ActorPath, actor::actor_ref::ActorRef as ClassicActorRef};

use crate::internal::{actor_ref::ActorRefImpl, adapter::CarriedMessage};

/// The reference a context gives back for a child it spawned, before the
/// caller restores the child's message type.
///
/// A message of the erased type is sent through `tell`, which the child's
/// [`ChildBehavior`](crate::context::ChildBehavior) made knowing the child's
/// message type: it puts the message in the envelope of that type, so the
/// child's adapter receives one kind of envelope whichever reference sent it.
pub(crate) struct ErasedClassicRef {
  target: ClassicActorRef,
  no_sender: ClassicActorRef,
  path: ActorPath,
  tell: fn(&ClassicActorRef, Box<dyn Any + Send>, ClassicActorRef),
}

impl ErasedClassicRef {
  /// Wraps `target`, sending a message of the erased type through `tell`.
  pub(crate) fn new(
    target: ClassicActorRef,
    no_sender: ClassicActorRef,
    tell: fn(&ClassicActorRef, Box<dyn Any + Send>, ClassicActorRef),
  ) -> Self {
    let path = target.path();
    Self { target, no_sender, path, tell }
  }
}

impl ActorRefImpl<Box<dyn Any + Send>> for ErasedClassicRef {
  fn tell(&self, message: Box<dyn Any + Send>) {
    (self.tell)(&self.target, message, self.no_sender.clone());
  }

  fn tell_any(&self, message: Box<dyn Any + Send>) {
    self.target.tell(CarriedMessage::new(message), self.no_sender.clone());
  }

  fn path(&self) -> &ActorPath {
    &self.path
  }

  fn uid(&self) -> i32 {
    self.target.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    Some(self.target.clone())
  }
}
