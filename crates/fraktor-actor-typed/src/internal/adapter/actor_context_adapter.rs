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

use alloc::{boxed::Box, format, sync::Arc, vec::Vec};
use core::{
  any::{Any, TypeId},
  convert::Infallible,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    scheduler::{Cancellable, FnSchedulerTask},
    supervision::SupervisorStrategy,
    ActorContext as ClassicActorContext, ActorCreationError, DeadLetter, Dropped, Props as ClassicProps,
  },
  routing::TimeoutException,
};
use spin::Mutex;

use crate::{
  actor_ref::ActorRef,
  behavior::Behavior,
  context::{ActorContext, AskRequest, ChildBehavior, ErasedMessageAdapter, ScheduleOncePayload},
  internal::{
    adapter::{
      ActorAdapterState, AdaptMessage, AdaptWithRegisteredMessageAdapter, AskSlot, AskTimeoutTask, CarriedMessage,
      ClassicRef, ErasedClassicRef, KernelActorLogger,
    },
    supervision::SupervisorSignal,
    timer::{ActorTimers, ActorTimersHandle},
  },
  logging::ActorLogger,
  timer::TimerScheduler,
};

fn tell_erased(target: &ClassicActorRef, message: Box<dyn Any + Send>, no_sender: ClassicActorRef) {
  target.tell(CarriedMessage::new(message), no_sender);
}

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
  state: &'a mut ActorAdapterState<T>,
  logger: &'a mut KernelActorLogger,
}

impl<'a, 'k, T: Send + 'static> ActorContextAdapter<'a, 'k, T> {
  /// Wraps `classic` for an actor that runs `current`, keeps the behavior of a
  /// failed unstash in `on_failure`, owns the registered message adapters, and
  /// borrows the actor's logger.
  pub(crate) fn new(
    classic: &'a mut ClassicActorContext<'k>,
    current: &'a Behavior<T>,
    on_failure: &'a mut Option<Behavior<T>>,
    state: &'a mut ActorAdapterState<T>,
    logger: &'a mut KernelActorLogger,
  ) -> Self {
    Self { classic, current, on_failure, state, logger }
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
    self.state.remember_typed_child(child.clone());
    ActorRef::new(Arc::new(ErasedClassicRef::new(child, self.classic.dead_letters(), behavior.tell_classic())))
  }

  /// Starts a classic child under `name`, or under the name the kernel
  /// generates.
  ///
  /// A named child takes this actor's strategy through the kernel's
  /// `actor_of`; an anonymous child is given the same strategy, which this
  /// actor's state builds.
  fn classic_actor_of(
    &mut self,
    props: ClassicProps,
    name: Option<&str>,
  ) -> Option<Result<ClassicActorRef, ActorCreationError>> {
    let child = match name {
      | Some(name) => self.classic.actor_of(props, name),
      | None => Ok(self.classic.actor_of_with_strategy(props, self.state.supervisor_strategy())),
    };
    Some(child)
  }

  fn lend_classic(&mut self, use_classic: &mut dyn FnMut(&mut ClassicActorContext<'_>)) -> bool {
    use_classic(self.classic);
    true
  }

  fn stop_child(&mut self, child: &ActorRef<Infallible>) {
    let own = self.self_ref();
    if child.path().parent() == *own.path() {
      let classic = Self::to_classic(child);
      if self.classic.try_remove_function_ref(&classic) {
        return;
      }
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
    let target = Self::to_classic(other);
    {
      let mut watched = self.state.watched_refs.lock();
      if !watched.iter().any(|existing| existing == &target) {
        watched.push(target.clone());
      }
    }
    self.classic.watch(&target);
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    let target = Self::to_classic(other);
    let removed = {
      let mut watched = self.state.watched_refs.lock();
      watched.iter().position(|existing| existing == &target).map(|idx| watched.swap_remove(idx))
    };
    drop(removed);
    self.classic.unwatch(&target);
  }

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: T)
  where
    T: PartialEq,
  {
    let target = Self::to_classic(other);
    self.classic.watch_with(&target, CarriedMessage::new(message));
    let removed = {
      let mut watched = self.state.watched_refs.lock();
      watched.iter().position(|existing| existing == &target).map(|idx| watched.swap_remove(idx))
    };
    drop(removed);
  }

  fn log(&self) -> &dyn ActorLogger {
    self.logger
  }

  fn set_logger_name(&mut self, name: &str) {
    self.logger.set_logger_name(name);
  }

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

  fn take_behavior_on_failure(&mut self) -> Option<Behavior<T>> {
    self.on_failure.take()
  }

  fn cancel_all_timers(&mut self) {
    if let Some(timers) = &self.state.timers {
      timers.cancel_every_timer();
    }
  }

  fn now_monotonic(&self) -> Duration {
    self.classic.monotonic_time().unwrap_or(Duration::ZERO)
  }

  fn publish_dropped(&mut self, reason: &str) {
    let recipient = self.classic.self_ref();
    self.classic.publish_event(Dropped::new((), reason, None, recipient));
  }

  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    let self_classic = self.classic.self_ref();
    let no_sender = self.classic.dead_letters();
    let pending = Arc::clone(&self.state.pending_supervisor_signals);
    let task = Arc::new(FnSchedulerTask::new(move || {
      pending.lock().push(signal);
      self_classic.tell(signal, no_sender.clone());
    }));
    let scheduler = self.classic.scheduler();
    match scheduler.schedule_once(delay, task, self.classic.default_task_executor()) {
      | Ok(cancellable) => cancellable,
      | Err(error) => panic!("schedule_supervisor_signal could not be scheduled: {error}"),
    }
  }

  fn timer_scheduler(&mut self) -> TimerScheduler<T>
  where
    T: Clone + Send + Sync,
  {
    // Pekko's `ActorContextImpl.timer` makes one `TimerSchedulerImpl` for the
    // actor the first time it is asked for, and every `withTimers` shares it.
    let timers = match &self.state.timers {
      | Some(timers) => Arc::clone(timers),
      | None => {
        let timers: Arc<dyn ActorTimersHandle<T>> = Arc::new(ActorTimers::new(
          self.classic.self_ref(),
          self.classic.dead_letters(),
          self.classic.scheduler(),
          self.classic.default_task_executor(),
        ));
        self.state.timers = Some(Arc::clone(&timers));
        timers
      },
    };
    TimerScheduler::new(timers.as_scheduler())
  }

  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    _target: &ActorRef<Infallible>,
    payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    // Pekko's `ActorContextAdapter.scheduleOnce` reserves one send through the
    // system's scheduler; a cancelled reservation drops the message unsent.
    let payload = Mutex::new(Some(payload));
    let task = Arc::new(FnSchedulerTask::new(move || {
      if let Some(payload) = payload.lock().take() {
        payload.deliver();
      }
    }));
    let scheduler = self.classic.scheduler();
    match scheduler.schedule_once(delay, task, self.classic.default_task_executor()) {
      | Ok(cancellable) => cancellable,
      | Err(error) => panic!("schedule_once could not be scheduled: {error}"),
    }
  }

  fn spawn_message_adapter_erased(
    &mut self,
    adapt: ErasedMessageAdapter<T>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    let self_classic = self.classic.self_ref();
    let no_sender = self.classic.dead_letters();
    let no_sender_handler = no_sender.clone();
    let func_ref = self.classic.add_function_ref_with_name(name.unwrap_or(""), move |_sender, msg| {
      if let Some(carried) = msg.downcast_ref::<CarriedMessage<Box<dyn Any + Send>>>() {
        if let Some(payload) = carried.take() {
          let adapt = Arc::clone(&adapt);
          self_classic.tell(AdaptMessage::new(move || adapt(payload)), no_sender_handler.clone());
        }
      }
    });
    ActorRef::new(Arc::new(ErasedClassicRef::new(func_ref.as_actor_ref(), no_sender, tell_erased)))
  }

  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    _message_type_name: &'static str,
    adapt: ErasedMessageAdapter<T>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.state.message_adapters.retain(|(ty, _)| *ty != message_type);
    self.state.message_adapters.insert(0, (message_type, adapt));
    if let Some(existing) = self.state.message_adapter_ref.as_ref() {
      return existing.clone();
    }
    let self_classic = self.classic.self_ref();
    let no_sender = self.classic.dead_letters();
    let no_sender_handler = no_sender.clone();
    let func_ref = self.classic.add_function_ref_with_name("adapter", move |_sender, msg| {
      if let Some(carried) = msg.downcast_ref::<CarriedMessage<Box<dyn Any + Send>>>() {
        if let Some(payload) = carried.take() {
          self_classic.tell(AdaptWithRegisteredMessageAdapter::new(payload), no_sender_handler.clone());
        }
      }
    });
    let created = ActorRef::new(Arc::new(ErasedClassicRef::new(func_ref.as_actor_ref(), no_sender, tell_erased)));
    self.state.message_adapter_ref = Some(created.clone());
    created
  }

  fn ask_erased(&mut self, request: AskRequest<T>) {
    let self_classic = self.classic.self_ref();
    let no_sender = self.classic.dead_letters();
    let target = request.target().clone();
    let target_terminated = target.classic_ref().is_some_and(|c| c.is_terminated());
    if target_terminated {
      let msg = format!("Recipient[{target:?}] had already been terminated.");
      let mapper = request.into_map_response();
      self_classic.tell(AdaptMessage::new(move || mapper(Err(TimeoutException::new(msg)))), no_sender);
      return;
    }
    let timeout = request.response_timeout();
    if timeout.is_zero() {
      let msg = format!("Timeout length must be positive, question not sent to [{target:?}]");
      let mapper = request.into_map_response();
      self_classic.tell(AdaptMessage::new(move || mapper(Err(TimeoutException::new(msg)))), no_sender);
      return;
    }

    let slot = Arc::new(Mutex::new(AskSlot::new()));
    let slot_for_reply = Arc::downgrade(&slot);
    let self_for_reply = self_classic.clone();
    let no_sender_reply = no_sender.clone();
    let mapper = Arc::clone(request.map_response());
    let mapper_for_reply = Arc::clone(&mapper);

    let reply_func = self.classic.add_function_ref(move |_sender, msg| {
      let Some(payload) = msg.downcast_ref::<CarriedMessage<Box<dyn Any + Send>>>().and_then(|carried| carried.take())
      else {
        return;
      };
      // The slot lives while the ask waits; a reply after it is gone, or one
      // that loses the completion, goes to dead letters as Pekko's completed
      // `PromiseActorRef` sends it.
      let completion = slot_for_reply.upgrade().map(|slot| slot.lock().complete());
      match completion {
        | Some(completion) if completion.won => {
          if let Some(c) = completion.cancellable {
            let _cancelled = c.cancel();
          }
          let mapper = Arc::clone(&mapper_for_reply);
          self_for_reply
            .tell(AdaptMessage::completing_ask(move || mapper(Ok(payload)), completion.reply), no_sender_reply.clone());
        },
        | _ => no_sender_reply.tell(CarriedMessage::new(payload), no_sender_reply.clone()),
      }
    });
    slot.lock().set_reply(reply_func.clone());

    let reply_ref =
      ActorRef::new(Arc::new(ErasedClassicRef::new(reply_func.as_actor_ref(), no_sender.clone(), tell_erased)));

    let target_path = request.target().path().clone();
    let req_type = request.request_type_name();
    let timeout_ms = timeout.as_millis();
    let self_for_timeout = self_classic.clone();
    let no_sender_timeout = no_sender.clone();
    let mapper_for_timeout = Arc::clone(&mapper);
    let timeout_task = Arc::new(AskTimeoutTask::new(Arc::clone(&slot), move |reply| {
      let msg = format!(
        "Ask timed out on [{target_path}] after [{timeout_ms} ms]. Message of type [{req_type}]. \
         A typical reason for `AskTimeoutException` is that the recipient actor didn't send a reply."
      );
      self_for_timeout.tell(
        AdaptMessage::completing_ask(move || mapper_for_timeout(Err(TimeoutException::new(msg))), reply),
        no_sender_timeout,
      );
    }));

    let scheduler = self.classic.scheduler();
    let executor = self.classic.default_task_executor();
    match scheduler.schedule_once(timeout, timeout_task, executor) {
      | Ok(cancellable) => {
        let cancel_now = slot.lock().set_cancellable(cancellable);
        if let Some(c) = cancel_now {
          let _cancelled = c.cancel();
        }
      },
      | Err(err) => {
        let completion = slot.lock().complete();
        drop(completion.cancellable);
        if completion.won {
          let msg = format!("Ask could not be scheduled on [{target:?}]: {err}");
          self_classic.tell(
            AdaptMessage::completing_ask(move || mapper(Err(TimeoutException::new(msg))), completion.reply),
            no_sender,
          );
        }
        return;
      },
    }
    // Pekko's `PromiseActorRef` starts the timeout before `createRequest` runs,
    // so the time to make the request counts, and a request that panics still
    // completes by the timeout, which removes the reply reference.
    drop(request.send(reply_ref));
  }
}
