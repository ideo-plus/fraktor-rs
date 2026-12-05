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

use std::collections::VecDeque;

use fraktor_actor_kernel::kernel::{
  actor_path::{ActorPath, RootActorPath},
  address::Address,
};
use fraktor_actor_typed::{actor_ref::ActorRef, behavior::Behavior, context::ActorContext};

use crate::behavior_test_kit::{
  effect::Effect,
  test_inbox::{next_uid, TestInbox},
};

/// An actor context with no actor system behind it.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.internal.StubbedActorContext`
/// and the dead letters of its `ActorSystemStub`. Messages sent to the actor's
/// own reference land in its [`self_inbox`](Self::self_inbox), and messages
/// sent to the dead letters land in [`dead_letters`](Self::dead_letters).
pub struct StubbedActorContext<T: 'static> {
  self_inbox: TestInbox<T>,
  dead_letters: TestInbox<T>,
  current: Option<Behavior<T>>,
  unhandled: Vec<T>,
  effects: VecDeque<Effect>,
}

impl<T: Send + 'static> StubbedActorContext<T> {
  /// Creates the context of an actor named `name`, under the user guardian
  /// of a stubbed system, that runs no behavior.
  ///
  /// Mirrors `new StubbedActorContext(name, currentBehaviorProvider)` with a
  /// provider that is never called: asking this context for its current
  /// behavior panics.
  pub fn new(name: &str) -> Self {
    Self::at(Self::user_guardian().with_child(name), next_uid())
  }

  /// Creates the context of the actor at `path` with `uid`.
  pub(crate) fn at(path: ActorPath, uid: i32) -> Self {
    let dead_letters = TestInbox::at(Self::system_root().with_child("deadLetters"), next_uid());
    Self {
      self_inbox: TestInbox::at(path, uid),
      dead_letters,
      current: None,
      unhandled: Vec::new(),
      effects: VecDeque::new(),
    }
  }

  /// Returns the path of the user guardian of the stubbed system.
  pub(crate) fn user_guardian() -> ActorPath {
    Self::system_root().with_child("user")
  }

  fn system_root() -> RootActorPath {
    RootActorPath::new(Address::new("pekko", "StubbedActorContext"))
  }

  /// Sets the behavior [`ActorContext::current_behavior`] answers with.
  pub(crate) fn set_current_behavior(&mut self, behavior: Behavior<T>) {
    self.current = Some(behavior);
  }

  /// Returns the inbox of the actor's own reference.
  pub fn self_inbox(&self) -> &TestInbox<T> {
    &self.self_inbox
  }

  /// Returns the inbox of the messages sent to the dead letters.
  pub fn dead_letters(&self) -> &TestInbox<T> {
    &self.dead_letters
  }

  /// Returns the messages the behavior left unhandled, oldest first.
  pub fn unhandled_messages(&self) -> &[T] {
    &self.unhandled
  }

  /// Forgets the messages the behavior left unhandled.
  pub fn clear_unhandled(&mut self) {
    self.unhandled.clear();
  }

  /// Takes the oldest recorded effect out of the record.
  pub(crate) fn poll_effect(&mut self) -> Option<Effect> {
    self.effects.pop_front()
  }
}

impl<T: Send + 'static> ActorContext<T> for StubbedActorContext<T> {
  fn self_ref(&self) -> ActorRef<T> {
    self.self_inbox.actor_ref().clone()
  }

  fn current_behavior(&self) -> Behavior<T> {
    match &self.current {
      | Some(behavior) => behavior.clone(),
      | None => panic!("the stubbed actor context of {} runs no behavior", self.self_inbox.actor_ref().path()),
    }
  }

  fn on_unhandled(&mut self, message: T) {
    self.unhandled.push(message);
  }

  fn send_to_dead_letters(&mut self, message: T) {
    self.dead_letters.actor_ref().tell(message);
  }
}
