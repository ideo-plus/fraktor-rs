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

use std::{
  any::{type_name, Any},
  collections::{BTreeMap, VecDeque},
  convert::Infallible,
};

use fraktor_actor_kernel::kernel::{
  actor_path::{ActorPath, RootActorPath},
  address::Address,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::Behavior,
  context::{ActorContext, ChildBehavior},
};

use crate::behavior_test_kit::{
  behavior_test_kit_value::BehaviorTestKit,
  effect::Effect,
  spawned::Spawned,
  spawned_anonymous::SpawnedAnonymous,
  stubbed_child::StubbedChild,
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
  effects: VecDeque<Effect<T>>,
  children: BTreeMap<String, StubbedChild>,
  anonymous_children: u64,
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
    Self::with_inbox(TestInbox::at(path, uid))
  }

  /// Creates the context of the actor whose own inbox is `self_inbox`.
  pub(crate) fn with_inbox(self_inbox: TestInbox<T>) -> Self {
    let dead_letters = TestInbox::at(Self::dead_letters_path(), next_uid());
    Self {
      self_inbox,
      dead_letters,
      current: None,
      unhandled: Vec::new(),
      effects: VecDeque::new(),
      children: BTreeMap::new(),
      anonymous_children: 0,
    }
  }

  /// Returns the path of the user guardian of the stubbed system.
  pub(crate) fn user_guardian() -> ActorPath {
    Self::system_root().with_child("user")
  }

  /// Returns the path of the dead letters of the stubbed system.
  pub(crate) fn dead_letters_path() -> ActorPath {
    Self::system_root().with_child("deadLetters")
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
  pub(crate) fn poll_effect(&mut self) -> Option<Effect<T>> {
    self.effects.pop_front()
  }

  /// Returns whether an effect is recorded and not taken yet.
  pub(crate) fn has_effects(&self) -> bool {
    !self.effects.is_empty()
  }

  /// Returns the inbox of `child`, a child this context spawned.
  ///
  /// Mirrors `StubbedActorContext.childInbox(ref)`. The child started when it
  /// was spawned.
  ///
  /// # Panics
  ///
  /// Panics when `child` is not a child of this context, or its messages are
  /// not of type `U`.
  pub fn child_inbox<U: Send + 'static>(&mut self, child: &ActorRef<U>) -> &TestInbox<U> {
    self.child_test_kit(child).self_inbox()
  }

  /// Returns the inbox of the child named `name`, when this context spawned
  /// one.
  ///
  /// Mirrors `StubbedActorContext.childInbox(name)`. The child started when it
  /// was spawned.
  ///
  /// # Panics
  ///
  /// Panics when the messages of the child are not of type `U`.
  pub fn child_inbox_named<U: Send + 'static>(&mut self, name: &str) -> Option<&TestInbox<U>> {
    self.children.get_mut(name).map(|child| child.test_kit::<U>().self_inbox())
  }

  /// Returns the test kit of `child`, a child this context spawned.
  ///
  /// Mirrors `StubbedActorContext.childTestKit`. The child started when it
  /// was spawned; its test kit takes over what it did while it started.
  ///
  /// # Panics
  ///
  /// Panics when `child` is not a child of this context, or its messages are
  /// not of type `U`.
  pub fn child_test_kit<U: Send + 'static>(&mut self, child: &ActorRef<U>) -> &mut BehaviorTestKit<U> {
    let own = self.self_inbox.actor_ref().clone();
    match self.children.get_mut(child.path().name()) {
      | Some(stubbed) if stubbed.actor_ref() == child => stubbed.test_kit(),
      | _ => panic!("{child:?} is not a child of {own:?}"),
    }
  }

  /// Returns whether this context has a child named `name`.
  pub(crate) fn has_child(&self, name: &str) -> bool {
    self.children.contains_key(name)
  }

  /// Returns the names of the children, in order.
  ///
  /// Mirrors `StubbedActorContext.childrenNames`.
  pub(crate) fn children_names(&self) -> Vec<&str> {
    self.children.keys().map(String::as_str).collect()
  }

  /// Records that the behavior watches `other`, to be sent `message`, without
  /// asking for the message type's equality.
  ///
  /// A child that starts records its `watchWith` with the message boxed.
  pub(crate) fn record_watched_with(&mut self, other: &ActorRef<Infallible>, message: T) {
    self.effects.push_back(Effect::WatchedWith(other.clone(), message));
  }

  fn next_anonymous_name(&mut self) -> String {
    let name = base64(self.anonymous_children);
    self.anonymous_children += 1;
    name
  }
}

impl StubbedActorContext<Box<dyn Any + Send>> {
  /// Returns this context of a child that started, typed with the child's
  /// message type `U`, whose own messages and dead letters are read through
  /// `self_inbox` and `dead_letters`.
  ///
  /// # Panics
  ///
  /// Panics when a message the child recorded is not of type `U`.
  pub(crate) fn into_typed<U: Send + 'static>(
    self,
    self_inbox: TestInbox<U>,
    dead_letters: TestInbox<U>,
  ) -> StubbedActorContext<U> {
    let typed = |message: Box<dyn Any + Send>| match message.downcast::<U>() {
      | Ok(message) => *message,
      | Err(_) => panic!("{:?} does not take messages of {}", self_inbox.actor_ref(), type_name::<U>()),
    };
    StubbedActorContext {
      unhandled: self.unhandled.into_iter().map(&typed).collect(),
      effects: self.effects.into_iter().map(|effect| effect.map_message(&typed)).collect(),
      self_inbox,
      dead_letters,
      current: None,
      children: self.children,
      anonymous_children: self.anonymous_children,
    }
  }
}

/// Encodes `number` as Pekko's `Helpers.base64` does, after a `$`.
fn base64(mut number: u64) -> String {
  const CHARS: &[u8; 64] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+~";
  let mut name = String::from("$");
  loop {
    name.push(char::from(CHARS[(number & 63) as usize]));
    number >>= 6;
    if number == 0 {
      return name;
    }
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

  fn children(&self) -> Vec<ActorRef<Infallible>> {
    self.children.values().map(|child| child.actor_ref().to_nothing()).collect()
  }

  fn child(&self, name: &str) -> Option<ActorRef<Infallible>> {
    self.children.get(name).map(|child| child.actor_ref().to_nothing())
  }

  fn spawn_child(&mut self, behavior: ChildBehavior, name: Option<&str>) -> ActorRef<Box<dyn Any + Send>> {
    let child_name = match name {
      | Some(name) if self.children.contains_key(name) => panic!("actor name {name} is already taken"),
      | Some(name) => name.to_owned(),
      | None => self.next_anonymous_name(),
    };
    let path = self.self_inbox.actor_ref().path().with_child(&child_name);
    let child = StubbedChild::new(behavior.clone(), path, next_uid());
    let actor_ref = child.actor_ref().clone();
    self.children.insert(child_name.clone(), child);
    let effect = match name {
      | Some(_) => Effect::Spawned(Spawned::of(behavior, &child_name, actor_ref.to_nothing())),
      | None => Effect::SpawnedAnonymous(SpawnedAnonymous::of(behavior, actor_ref.to_nothing())),
    };
    self.effects.push_back(effect);
    actor_ref
  }

  fn stop_child(&mut self, child: &ActorRef<Infallible>) {
    self.effects.push_back(Effect::Stopped(child.path().name().to_owned()));
    let own = self.self_inbox.actor_ref();
    if child.path().parent() != *own.path() {
      panic!(
        "Only direct children of an actor can be stopped through the actor context, but [{child:?}] is not a child \
         of [{own:?}]. Stopping other actors has to be expressed as an explicit stop message that the actor accepts."
      );
    }
    self.children.remove(child.path().name());
  }

  fn watch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.effects.push_back(Effect::Watched(other.clone()));
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.effects.push_back(Effect::Unwatched(other.clone()));
  }

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: T)
  where
    T: PartialEq,
  {
    self.effects.push_back(Effect::WatchedWith(other.clone(), message));
  }
}
