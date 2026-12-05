// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The actor context of a synchronous test.

use fraktor_actor_kernel::kernel::actor_path::ActorPath;
use fraktor_actor_typed::{actor_ref::ActorRef, context::ActorContext};

use crate::behavior_test_kit::test_inbox::TestInbox;

/// An actor context with no actor system behind it.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.internal.StubbedActorContext`.
/// Messages sent to the actor's own reference land in its
/// [`self_inbox`](Self::self_inbox).
pub struct StubbedActorContext<T> {
  self_inbox: TestInbox<T>,
}

impl<T: Send + 'static> StubbedActorContext<T> {
  /// Creates the context of the actor at `path` with `uid`.
  pub(crate) fn at(path: ActorPath, uid: i32) -> Self {
    Self { self_inbox: TestInbox::at(path, uid) }
  }

  /// Returns the inbox of the actor's own reference.
  pub fn self_inbox(&self) -> &TestInbox<T> {
    &self.self_inbox
  }
}

impl<T: Send + 'static> ActorContext<T> for StubbedActorContext<T> {
  fn self_ref(&self) -> ActorRef<T> {
    self.self_inbox.actor_ref().clone()
  }
}
