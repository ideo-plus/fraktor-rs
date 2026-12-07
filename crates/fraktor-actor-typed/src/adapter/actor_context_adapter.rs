// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The context of a typed actor that runs in a kernel system.

use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::{
  any::{Any, TypeId},
  convert::Infallible,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{ActorContext as ClassicActorContext, DeadLetter},
  actor_ref::ActorRef as ClassicActorRef,
  scheduler::Cancellable,
  supervision::SupervisorStrategy,
};

use crate::{
  actor_ref::ActorRef,
  adapter::{CarriedMessage, ClassicRef, ErasedClassicRef},
  behavior::Behavior,
  context::{ActorContext, AskRequest, ChildBehavior, ErasedMessageAdapter},
  logging::{ActorLogger, NoopActorLogger},
  timer::TimerScheduler,
};

/// The typed context a behavior sees while its actor handles one input.
///
/// Mirrors `ActorContextAdapter`. It borrows the kernel's context for the
/// one delivery the actor is handling, and answers with the behavior the
/// actor runs at the start of that delivery. It also borrows the actor's
/// slot for the behavior a failed unstash leaves behind.
pub(crate) struct ActorContextAdapter<'a, 'k, T: 'static> {
  classic: &'a mut ClassicActorContext<'k>,
  current: &'a Behavior<T>,
  on_failure: &'a mut Option<Behavior<T>>,
}

impl<'a, 'k, T: Send + 'static> ActorContextAdapter<'a, 'k, T> {
  /// Wraps `classic` for an actor that runs `current` and keeps the
  /// behavior of a failed unstash in `on_failure`.
  pub(crate) fn new(
    classic: &'a mut ClassicActorContext<'k>,
    current: &'a Behavior<T>,
    on_failure: &'a mut Option<Behavior<T>>,
  ) -> Self {
    Self { classic, current, on_failure }
  }

  /// Returns the typed reference to the actor the kernel names `target`.
  fn typed_ref<U: Send + 'static>(&self, target: ClassicActorRef) -> ActorRef<U> {
    ActorRef::new(Arc::new(ClassicRef::new(target, self.classic.dead_letters())))
  }

  /// Returns the kernel's reference to `other`.
  ///
  /// # Panics
  ///
  /// Panics when no kernel actor is behind `other`, as Pekko's `toClassic`
  /// throws `UnsupportedOperationException`.
  fn to_classic(other: &ActorRef<Infallible>) -> ClassicActorRef {
    match other.classic_ref() {
      | Some(classic) => classic,
      | None => panic!("Only adapted classic ActorRefs permissible ({other:?})"),
    }
  }
}

impl<T: Send + 'static> ActorContext<T> for ActorContextAdapter<'_, '_, T> {
  fn self_ref(&self) -> ActorRef<T> {
    self.typed_ref(self.classic.self_ref())
  }

  fn current_behavior(&self) -> Behavior<T> {
    self.current.clone()
  }

  fn on_unhandled(&mut self, message: T) {
    self.classic.unhandled(CarriedMessage::new(message));
  }

  fn send_to_dead_letters(&mut self, message: T) {
    let own = self.classic.self_ref();
    let letter = DeadLetter::new(CarriedMessage::new(message), own.clone(), own.clone());
    self.classic.dead_letters().tell(letter, own);
  }

  fn children(&self) -> Vec<ActorRef<Infallible>> {
    self.classic.children().into_iter().map(|child| self.typed_ref(child)).collect()
  }

  fn child(&self, name: &str) -> Option<ActorRef<Infallible>> {
    self.classic.child(name).map(|child| self.typed_ref(child))
  }

  /// Spawns the child under `name`, or under the name the kernel generates
  /// for an anonymous child.
  ///
  /// Mirrors `ActorRefFactoryAdapter.spawn` and `spawnAnonymous`, which call
  /// the classic `actorOf(props, name)` and `actorOf(props)`. The kernel
  /// places an anonymous child under the strategy it is given, which is the
  /// typed parent's own: it stops a child that fails.
  fn spawn_child(&mut self, behavior: ChildBehavior, name: Option<&str>) -> ActorRef<Box<dyn Any + Send>> {
    let props = behavior.classic_props();
    let child = match name {
      | Some(name) => self.classic.actor_of(props, name).unwrap_or_else(|error| panic!("{error}")),
      | None => self.classic.actor_of_with_strategy(props, SupervisorStrategy::stopping_strategy()),
    };
    ActorRef::new(Arc::new(ErasedClassicRef::new(child, self.classic.dead_letters(), behavior.tell_classic())))
  }

  fn stop_child(&mut self, child: &ActorRef<Infallible>) {
    let own = self.self_ref();
    if child.path().parent() == *own.path() {
      let classic = Self::to_classic(child);
      if self.classic.child(child.path().name()).as_ref() == Some(&classic) {
        self.classic.stop(&classic);
      }
    } else if *child == own {
      panic!(
        "Only direct children of an actor can be stopped through the actor context, but you tried to stop [{own:?}] \
         by passing its ActorRef to the `stop` method. Stopping self has to be expressed as explicitly returning a \
         Stop Behavior with `Behaviors.stopped`."
      );
    } else {
      panic!(
        "Only direct children of an actor can be stopped through the actor context, but [{child:?}] is not a child \
         of [{own:?}]. Stopping other actors has to be expressed as an explicit stop message that the actor accepts."
      );
    }
  }

  fn watch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.classic.watch(&Self::to_classic(other));
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.classic.unwatch(&Self::to_classic(other));
  }

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: T)
  where
    T: PartialEq,
  {
    self.classic.watch_with(&Self::to_classic(other), CarriedMessage::new(message));
  }

  fn log(&self) -> &dyn ActorLogger {
    NoopActorLogger::instance()
  }

  fn set_logger_name(&mut self, _name: &str) {}

  fn keep_behavior_on_failure(&mut self, behavior: &Behavior<T>) -> bool {
    if self.on_failure.is_some() {
      return false;
    }
    *self.on_failure = Some(behavior.clone());
    true
  }

  fn forget_behavior_on_failure(&mut self) {
    *self.on_failure = None;
  }

  fn timer_scheduler(&mut self) -> TimerScheduler<T>
  where
    T: Clone + Send + Sync,
  {
    panic!("ActorContextAdapter::timer_scheduler is not implemented on the actor system yet (#1967)")
  }

  fn schedule_once_erased(
    &mut self,
    _delay: Duration,
    _target: &ActorRef<Infallible>,
    _message: Arc<dyn Any + Send + Sync>,
  ) -> Arc<dyn Cancellable> {
    panic!("ActorContextAdapter::schedule_once is not implemented on the actor system yet (#1967)")
  }

  fn spawn_message_adapter_erased(
    &mut self,
    _adapt: ErasedMessageAdapter<T>,
    _name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    panic!("ActorContextAdapter::spawn_message_adapter is not implemented on the actor system yet (#1942)")
  }

  fn message_adapter_erased(
    &mut self,
    _message_type: TypeId,
    _message_type_name: &'static str,
    _adapt: ErasedMessageAdapter<T>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    panic!("ActorContextAdapter::message_adapter is not implemented on the actor system yet (#1942)")
  }

  fn ask_erased(&mut self, _request: AskRequest<T>) {
    panic!("ActorContextAdapter::ask is not implemented on the actor system yet (#1942)")
  }
}
