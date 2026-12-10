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

//! The typed view of an erased context.

use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::{
  any::{Any, TypeId},
  convert::Infallible,
  marker::PhantomData,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;

use crate::{
  actor_ref::ActorRef,
  behavior::Behavior,
  context::{ActorContext, AskRequest, ChildBehavior, ErasedMessageAdapter, ScheduleOncePayload},
  internal::context::{ErasedActorContext, ErasedTimerSchedulerView},
  logging::ActorLogger,
  timer::TimerScheduler,
};

/// Re-wraps a nested `Behavior<U>` into an outer intercepted behavior erased as `Box<dyn Any>`.
pub(crate) type RewrapBehaviorFn<'a, U> = &'a dyn Fn(&Behavior<U>) -> Box<dyn Any>;

/// Shows an [`ErasedActorContext`] to a behavior of `U` as its
/// [`ActorContext`].
pub(crate) struct ErasedContextView<'a, U: 'static> {
  erased: &'a mut dyn ErasedActorContext,
  fallback_current: Option<&'a Behavior<U>>,
  rewrap_on_failure: Option<RewrapBehaviorFn<'a, U>>,
  _message: PhantomData<fn(U)>,
}

impl<'a, U: 'static> ErasedContextView<'a, U> {
  /// Shows `erased` as the context of a behavior of `U`.
  pub(crate) fn new(erased: &'a mut dyn ErasedActorContext) -> Self {
    Self { erased, fallback_current: None, rewrap_on_failure: None, _message: PhantomData }
  }

  /// Shows `erased` as the context of a nested behavior `current` of `U`
  /// inside an interceptor that can re-wrap `Behavior<U>` into its outer type.
  pub(crate) fn with_nested(
    erased: &'a mut dyn ErasedActorContext,
    current: &'a Behavior<U>,
    rewrap_on_failure: Option<RewrapBehaviorFn<'a, U>>,
  ) -> Self {
    Self { erased, fallback_current: Some(current), rewrap_on_failure, _message: PhantomData }
  }
}

impl<U: Send + 'static> ActorContext<U> for ErasedContextView<'_, U> {
  fn self_ref(&self) -> ActorRef<U> {
    self.erased.self_ref().typed()
  }

  /// # Panics
  ///
  /// Always panics: a child that starts runs no behavior yet.
  fn current_behavior(&self) -> Behavior<U> {
    if let Some(boxed) = self.erased.current_behavior_erased() {
      if let Ok(behavior) = boxed.downcast::<Behavior<U>>() {
        return *behavior;
      }
    }
    if let Some(fallback) = self.fallback_current {
      return fallback.clone();
    }
    panic!("the child {} runs no behavior while it starts", self.erased.self_ref().path())
  }

  fn on_unhandled(&mut self, message: U) {
    self.erased.on_unhandled(Box::new(message));
  }

  fn send_to_dead_letters(&mut self, message: U) {
    self.erased.send_to_dead_letters(Box::new(message));
  }

  fn children(&self) -> Vec<ActorRef<Infallible>> {
    self.erased.children()
  }

  fn child(&self, name: &str) -> Option<ActorRef<Infallible>> {
    self.erased.child(name)
  }

  fn spawn_child(&mut self, behavior: ChildBehavior, name: Option<&str>) -> ActorRef<Box<dyn Any + Send>> {
    self.erased.spawn_child(behavior, name)
  }

  fn stop_child(&mut self, child: &ActorRef<Infallible>) {
    self.erased.stop_child(child);
  }

  fn watch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.erased.watch_ref(other);
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.erased.unwatch_ref(other);
  }

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: U)
  where
    U: PartialEq,
  {
    fn eq_typed<U: PartialEq + 'static>(left: &(dyn Any + Send), right: &(dyn Any + Send)) -> bool {
      match (left.downcast_ref::<U>(), right.downcast_ref::<U>()) {
        | (Some(l), Some(r)) => l == r,
        | _ => false,
      }
    }
    self.erased.watch_ref_with_eq(other, Box::new(message), eq_typed::<U>);
  }

  fn log(&self) -> &dyn ActorLogger {
    self.erased.log()
  }

  fn set_logger_name(&mut self, name: &str) {
    self.erased.set_logger_name(name);
  }

  fn timer_scheduler(&mut self) -> TimerScheduler<U>
  where
    U: Clone + Send + Sync,
  {
    let erased = self.erased.timer_scheduler_erased(ErasedTimerSchedulerView::<U>::clone_message);
    TimerScheduler::new(Arc::new(ErasedTimerSchedulerView::<U>::new(erased)))
  }

  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    target: &ActorRef<Infallible>,
    payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    self.erased.schedule_once_erased(delay, target, payload)
  }

  fn spawn_message_adapter_erased(
    &mut self,
    adapt: ErasedMessageAdapter<U>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    let erased_adapt: ErasedMessageAdapter<Box<dyn Any + Send>> =
      Arc::new(move |msg| Box::new(adapt(msg)) as Box<dyn Any + Send>);
    self.erased.spawn_message_adapter_erased(erased_adapt, name)
  }

  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    message_type_name: &'static str,
    adapt: ErasedMessageAdapter<U>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    let erased_adapt: ErasedMessageAdapter<Box<dyn Any + Send>> =
      Arc::new(move |msg| Box::new(adapt(msg)) as Box<dyn Any + Send>);
    self.erased.message_adapter_erased(message_type, message_type_name, erased_adapt)
  }

  fn ask_erased(&mut self, request: AskRequest<U>) {
    self.erased.ask_erased(request.map_target(|u| Box::new(u) as Box<dyn Any + Send>));
  }

  fn cancel_all_timers(&mut self) {
    self.erased.cancel_all_timers();
  }

  fn now_monotonic(&self) -> Duration {
    self.erased.now_monotonic()
  }

  fn schedule_supervisor_signal(
    &mut self,
    delay: Duration,
    signal: crate::internal::supervision::SupervisorSignal,
  ) -> Arc<dyn Cancellable> {
    self.erased.schedule_supervisor_signal(delay, signal)
  }

  fn keep_behavior_on_failure(&mut self, behavior: &Behavior<U>) -> bool {
    if self.erased.keep_behavior_on_failure_erased(Box::new(behavior.clone())) {
      return true;
    }
    if let Some(rewrap) = self.rewrap_on_failure {
      let outer = rewrap(behavior);
      return self.erased.keep_nested_behavior_on_failure_erased(Box::new(behavior.clone()), outer);
    }
    false
  }

  fn forget_behavior_on_failure(&mut self) {
    self.erased.forget_behavior_on_failure();
  }

  fn take_behavior_on_failure(&mut self) -> Option<Behavior<U>> {
    if let Some(boxed) = self.erased.take_nested_behavior_on_failure_erased() {
      if let Ok(nested) = boxed.downcast::<Behavior<U>>() {
        return Some(*nested);
      }
    }
    self.erased.take_behavior_on_failure_erased().and_then(|boxed| boxed.downcast::<Behavior<U>>().ok()).map(|b| *b)
  }

  fn publish_dropped(&mut self, reason: &str) {
    self.erased.publish_dropped(reason);
  }

  fn restart_stash_capacity(&self) -> usize {
    self.erased.restart_stash_capacity()
  }

  fn as_erased_context(&mut self) -> Option<&mut dyn ErasedActorContext> {
    Some(self.erased)
  }
}
