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
  sync::{Arc, Mutex, PoisonError},
  thread::{self, ThreadId},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor_path::{ActorPath, RootActorPath},
  address::Address,
  scheduler::Cancellable,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::Behavior,
  context::{ActorContext, ChildBehavior},
  logging::ActorLogger,
  timer::TimerScheduler,
};

use crate::behavior_test_kit::{
  actor_thread_guard::ActorThreadGuard,
  behavior_test_kit_value::BehaviorTestKit,
  captured_log_event::CapturedLogEvent,
  effect::Effect,
  scheduled::Scheduled,
  spawned::Spawned,
  spawned_anonymous::SpawnedAnonymous,
  stubbed_cancellable::StubbedCancellable,
  stubbed_child::StubbedChild,
  stubbed_logger::StubbedLogger,
  stubbed_timer_scheduler::StubbedTimerScheduler,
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
  effects: Arc<Mutex<VecDeque<Effect<T>>>>,
  children: BTreeMap<String, StubbedChild>,
  anonymous_children: u64,
  logger: StubbedLogger,
  current_actor_thread: Arc<Mutex<Option<ThreadId>>>,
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
      effects: Arc::new(Mutex::new(VecDeque::new())),
      children: BTreeMap::new(),
      anonymous_children: 0,
      logger: StubbedLogger::new(),
      current_actor_thread: Arc::new(Mutex::new(None)),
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

  /// Returns the log entries emitted through `context.log()`, oldest first,
  /// without clearing them.
  ///
  /// Mirrors `StubbedActorContext.logEntries`.
  pub fn log_entries(&self) -> Vec<CapturedLogEvent> {
    self.logger.entries()
  }

  /// Clears all captured log entries.
  ///
  /// Mirrors `StubbedActorContext.clearLog`.
  pub fn clear_log(&self) {
    self.logger.clear();
  }

  /// Marks the calling thread as the active actor thread until the returned
  /// guard is dropped.
  pub(crate) fn enter_actor_thread(&self) -> ActorThreadGuard {
    self.set_current_actor_thread();
    ActorThreadGuard::new(Arc::clone(&self.current_actor_thread))
  }

  fn set_current_actor_thread(&self) {
    let caller = thread::current().id();
    let existing = {
      let mut guard = self.current_actor_thread.lock().unwrap_or_else(PoisonError::into_inner);
      if let Some(active) = *guard {
        Some(active)
      } else {
        *guard = Some(caller);
        None
      }
    };
    if let Some(active) = existing {
      let own = self.self_inbox.actor_ref();
      panic!(
        "Invalid access by thread from the outside of {own:?}. Current message is processed by {active:?}, but also \
         accessed from {caller:?}."
      );
    }
  }

  fn check_current_actor_thread(&self) {
    let caller = thread::current().id();
    let active = *self.current_actor_thread.lock().unwrap_or_else(PoisonError::into_inner);
    match active {
      | Some(active_thread) if active_thread == caller => {},
      | Some(active_thread) => {
        let own = self.self_inbox.actor_ref();
        panic!(
          "Unsupported access to ActorContext operation from the outside of {own:?}. Current message is processed by \
           {active_thread:?}, but ActorContext was called from {caller:?}."
        );
      },
      | None => {
        let own = self.self_inbox.actor_ref();
        panic!(
          "Unsupported access to ActorContext from the outside of {own:?}. No message is currently processed by the \
           actor, but ActorContext was called from {caller:?}."
        );
      },
    }
  }

  /// Takes the oldest recorded effect out of the record.
  pub(crate) fn poll_effect(&mut self) -> Option<Effect<T>> {
    self.effects.lock().unwrap_or_else(PoisonError::into_inner).pop_front()
  }

  /// Returns whether an effect is recorded and not taken yet.
  pub(crate) fn has_effects(&self) -> bool {
    !self.effects.lock().unwrap_or_else(PoisonError::into_inner).is_empty()
  }

  fn push_effect(&self, effect: Effect<T>) {
    self.effects.lock().unwrap_or_else(PoisonError::into_inner).push_back(effect);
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
    self.push_effect(Effect::WatchedWith(other.clone(), message));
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
    let effects = {
      let mut guard = self.effects.lock().unwrap_or_else(PoisonError::into_inner);
      guard.drain(..).map(|effect| effect.map_message(&typed)).collect()
    };
    StubbedActorContext {
      unhandled: self.unhandled.into_iter().map(&typed).collect(),
      effects: Arc::new(Mutex::new(effects)),
      self_inbox,
      dead_letters,
      current: None,
      children: self.children,
      anonymous_children: self.anonymous_children,
      logger: self.logger,
      current_actor_thread: self.current_actor_thread,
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
    self.push_effect(effect);
    actor_ref
  }

  fn stop_child(&mut self, child: &ActorRef<Infallible>) {
    self.push_effect(Effect::Stopped(child.path().name().to_owned()));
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
    self.push_effect(Effect::Watched(other.clone()));
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.push_effect(Effect::Unwatched(other.clone()));
  }

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: T)
  where
    T: PartialEq,
  {
    self.push_effect(Effect::WatchedWith(other.clone(), message));
  }

  fn log(&self) -> &dyn ActorLogger {
    self.check_current_actor_thread();
    &self.logger
  }

  fn set_logger_name(&mut self, _name: &str) {
    self.check_current_actor_thread();
  }

  fn timer_scheduler(&mut self) -> TimerScheduler<T>
  where
    T: Clone + Send + Sync,
  {
    TimerScheduler::new(Arc::new(StubbedTimerScheduler::new(
      self.self_inbox.actor_ref().clone(),
      Arc::clone(&self.effects),
    )))
  }

  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    target: &ActorRef<Infallible>,
    message: Arc<dyn Any + Send + Sync>,
  ) -> Arc<dyn Cancellable> {
    self.push_effect(Effect::Scheduled(Scheduled::new(delay, target.clone(), message)));
    Arc::new(StubbedCancellable::new())
  }
}
