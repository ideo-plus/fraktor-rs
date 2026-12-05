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

//! A child spawned in a stubbed actor context.

use std::{
  any::{type_name, Any},
  sync::Arc,
};

use fraktor_actor_kernel::kernel::actor_path::ActorPath;
use fraktor_actor_typed::{actor_ref::ActorRef, context::ChildBehavior};

use crate::behavior_test_kit::{
  any_inbox_ref::AnyInboxRef, behavior_test_kit_value::BehaviorTestKit, message_queue::MessageQueue,
  test_inbox::TestInbox,
};

/// A child of a stubbed actor context.
///
/// Mirrors the `BehaviorTestKitImpl` that Pekko's `StubbedActorContext` keeps
/// for each child. The context does not know the child's message type when it
/// spawns the child, so it keeps the behavior and the inbox with the type
/// erased, and makes the child's test kit when the test first reads the child
/// with its type (docs/design/issue-1333-actor-context-spawn-stop-watch.md
/// §3).
pub(crate) struct StubbedChild {
  behavior: ChildBehavior,
  path: ActorPath,
  uid: i32,
  queue: MessageQueue,
  actor_ref: ActorRef<Box<dyn Any + Send>>,
  test_kit: Option<Box<dyn Any + Send>>,
}

impl StubbedChild {
  /// Creates the child at `path` with `uid` that runs `behavior`.
  pub(crate) fn new(behavior: ChildBehavior, path: ActorPath, uid: i32) -> Self {
    let queue = MessageQueue::default();
    let actor_ref = ActorRef::new(Arc::new(AnyInboxRef::new(path.clone(), uid, queue.clone())));
    Self { behavior, path, uid, queue, actor_ref, test_kit: None }
  }

  /// Returns the reference of the child.
  pub(crate) fn actor_ref(&self) -> &ActorRef<Box<dyn Any + Send>> {
    &self.actor_ref
  }

  /// Returns the test kit of the child, made and started with the child's
  /// behavior on the first call.
  ///
  /// # Panics
  ///
  /// Panics when the messages of the child are not of type `U`.
  pub(crate) fn test_kit<U: Send + 'static>(&mut self) -> &mut BehaviorTestKit<U> {
    if self.test_kit.is_none() {
      let Some(behavior) = self.behavior.downcast::<U>() else {
        panic!("{:?} does not take messages of {}", self.actor_ref, type_name::<U>());
      };
      let inbox = TestInbox::over(self.path.clone(), self.uid, self.queue.clone());
      self.test_kit = Some(Box::new(BehaviorTestKit::with_inbox(behavior, inbox)));
    }
    match self.test_kit.as_mut().and_then(|test_kit| test_kit.downcast_mut::<BehaviorTestKit<U>>()) {
      | Some(test_kit) => test_kit,
      | None => panic!("{:?} does not take messages of {}", self.actor_ref, type_name::<U>()),
    }
  }
}
