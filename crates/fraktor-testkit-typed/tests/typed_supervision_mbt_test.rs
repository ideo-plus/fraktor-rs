// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the runs of `crates/fraktor-actor-typed/specs/typed_supervision.qnt`
//! directly against real `Behaviors::supervise`, `SupervisorStrategy`,
//! `Behavior`, `StubbedActorContext`, and `SupervisorSignal` (#2196).

use std::{
  collections::BTreeMap,
  error::Error,
  fmt,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{scheduler::Cancellable, supervision::ActorError};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy, Terminated},
  context::ActorContext,
  internal::supervision::SupervisorSignal,
};
use fraktor_testkit_typed::behavior_test_kit::StubbedActorContext;
use serde::Deserialize;

#[derive(Debug)]
struct ErrA;

impl fmt::Display for ErrA {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("ErrA")
  }
}

impl Error for ErrA {}

#[derive(Debug)]
struct ErrB;

impl fmt::Display for ErrB {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("ErrB")
  }
}

impl Error for ErrB {}

fn de_itf_int<'de, D>(deserializer: D) -> Result<i64, D::Error>
where
  D: serde::Deserializer<'de>,
{
  #[derive(Deserialize)]
  #[serde(untagged)]
  enum ItfInt {
    Plain(i64),
    BigInt {
      #[serde(rename = "#bigint")]
      value: String,
    },
  }
  match ItfInt::deserialize(deserializer)? {
    | ItfInt::Plain(n) => Ok(n),
    | ItfInt::BigInt { value } => value.parse::<i64>().map_err(serde::de::Error::custom),
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  strategy: String,
  target_err: String,
  #[serde(deserialize_with = "de_itf_int")]
  max_restarts: i64,
  stop_children: bool,
  catcher_enabled: bool,
  phase: String,
  #[serde(deserialize_with = "de_itf_int")]
  restart_count: i64,
  #[serde(deserialize_with = "de_itf_int")]
  waiting_children: i64,
  #[serde(deserialize_with = "de_itf_int")]
  stash_len: i64,
  #[serde(deserialize_with = "de_itf_int")]
  dropped_count: i64,
  timers_active: bool,
  #[serde(deserialize_with = "de_itf_int")]
  pre_restart_count: i64,
  escalated: bool,
  child_failed_sent: bool,
  last_action: String,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Cmd {
  SpawnChild,
  ArmTimer,
  FailA,
  FailB,
  Ping,
}

/// Captures `SupervisorSignal`s and `Dropped` events for deterministic 1:1 replay
/// over a real `StubbedActorContext<Cmd>`.
struct ReplayContext {
  inner: StubbedActorContext<Cmd>,
  dropped_count: usize,
  scheduled_restart: Option<SupervisorSignal>,
  reset_signal: Option<SupervisorSignal>,
  timers_active: Arc<AtomicBool>,
  active_children: Vec<ActorRef<std::convert::Infallible>>,
  waiting_children: Vec<ActorRef<std::convert::Infallible>>,
}

impl ReplayContext {
  fn new(timers_active: Arc<AtomicBool>) -> Self {
    Self {
      inner: StubbedActorContext::new("supervised"),
      dropped_count: 0,
      scheduled_restart: None,
      reset_signal: None,
      timers_active,
      active_children: Vec::new(),
      waiting_children: Vec::new(),
    }
  }
}

impl ActorContext<Cmd> for ReplayContext {
  fn self_ref(&self) -> ActorRef<Cmd> {
    self.inner.self_ref()
  }

  fn current_behavior(&self) -> Behavior<Cmd> {
    self.inner.current_behavior()
  }

  fn on_unhandled(&mut self, message: Cmd) {
    self.inner.on_unhandled(message);
  }

  fn send_to_dead_letters(&mut self, message: Cmd) {
    self.inner.send_to_dead_letters(message);
  }

  fn children(&self) -> Vec<ActorRef<std::convert::Infallible>> {
    self.inner.children()
  }

  fn child(&self, name: &str) -> Option<ActorRef<std::convert::Infallible>> {
    self.inner.child(name)
  }

  fn spawn_child(
    &mut self,
    behavior: fraktor_actor_typed::context::ChildBehavior,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn std::any::Any + Send>> {
    let child = self.inner.spawn_child(behavior, name);
    self.active_children.push(child.to_nothing());
    child
  }

  fn stop_child(&mut self, child: &ActorRef<std::convert::Infallible>) {
    self.inner.stop_child(child);
    if let Some(pos) = self.active_children.iter().position(|c| c == child) {
      let stopped = self.active_children.swap_remove(pos);
      self.waiting_children.push(stopped);
    }
  }

  fn watch_ref(&mut self, other: &ActorRef<std::convert::Infallible>) {
    self.inner.watch_ref(other);
  }

  fn unwatch_ref(&mut self, other: &ActorRef<std::convert::Infallible>) {
    self.inner.unwatch_ref(other);
  }

  fn watch_ref_with(&mut self, other: &ActorRef<std::convert::Infallible>, message: Cmd)
  where
    Cmd: PartialEq,
  {
    self.inner.watch_ref_with(other, message);
  }

  fn log(&self) -> &dyn fraktor_actor_typed::logging::ActorLogger {
    self.inner.log()
  }

  fn set_logger_name(&mut self, name: &str) {
    self.inner.set_logger_name(name);
  }

  fn keep_behavior_on_failure(&mut self, behavior: &Behavior<Cmd>) -> bool {
    self.inner.keep_behavior_on_failure(behavior)
  }

  fn forget_behavior_on_failure(&mut self) {
    self.inner.forget_behavior_on_failure();
  }

  fn take_behavior_on_failure(&mut self) -> Option<Behavior<Cmd>> {
    self.inner.take_behavior_on_failure()
  }

  fn cancel_all_timers(&mut self) {
    self.inner.cancel_all_timers();
    self.timers_active.store(false, Ordering::SeqCst);
  }

  fn now_monotonic(&self) -> Duration {
    self.inner.now_monotonic()
  }

  fn publish_dropped(&mut self, _reason: &str) {
    self.dropped_count += 1;
  }

  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    match signal {
      | SupervisorSignal::ScheduledRestart { .. } => self.scheduled_restart = Some(signal),
      | SupervisorSignal::ResetRestartCount { .. } => self.reset_signal = Some(signal),
    }
    self.inner.schedule_supervisor_signal(delay, signal)
  }

  fn timer_scheduler(&mut self) -> fraktor_actor_typed::timer::TimerScheduler<Cmd> {
    self.inner.timer_scheduler()
  }

  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    target: &ActorRef<std::convert::Infallible>,
    payload: Box<dyn fraktor_actor_typed::context::ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    self.inner.schedule_once_erased(delay, target, payload)
  }

  fn spawn_message_adapter_erased(
    &mut self,
    adapt: fraktor_actor_typed::context::ErasedMessageAdapter<Cmd>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn std::any::Any + Send>> {
    self.inner.spawn_message_adapter_erased(adapt, name)
  }

  fn message_adapter_erased(
    &mut self,
    message_type: std::any::TypeId,
    message_type_name: &'static str,
    adapt: fraktor_actor_typed::context::ErasedMessageAdapter<Cmd>,
  ) -> ActorRef<Box<dyn std::any::Any + Send>> {
    self.inner.message_adapter_erased(message_type, message_type_name, adapt)
  }

  fn ask_erased(&mut self, request: fraktor_actor_typed::context::AskRequest<Cmd>) {
    self.inner.ask_erased(request);
  }

  fn as_erased_context(&mut self) -> Option<&mut dyn fraktor_actor_typed::internal::context::ErasedActorContext> {
    Some(self)
  }
}

impl fraktor_actor_typed::internal::context::ErasedActorContext for ReplayContext {
  fn self_ref(&self) -> ActorRef<Box<dyn std::any::Any + Send>> {
    ActorContext::self_ref(&self.inner).unsafe_upcast()
  }

  fn on_unhandled(&mut self, message: Box<dyn std::any::Any + Send>) {
    if let Ok(cmd) = message.downcast::<Cmd>() {
      ActorContext::on_unhandled(&mut self.inner, *cmd);
    }
  }

  fn send_to_dead_letters(&mut self, message: Box<dyn std::any::Any + Send>) {
    if let Ok(cmd) = message.downcast::<Cmd>() {
      ActorContext::send_to_dead_letters(&mut self.inner, *cmd);
    }
  }

  fn children(&self) -> Vec<ActorRef<std::convert::Infallible>> {
    ActorContext::children(&self.inner)
  }

  fn child(&self, name: &str) -> Option<ActorRef<std::convert::Infallible>> {
    ActorContext::child(&self.inner, name)
  }

  fn spawn_child(
    &mut self,
    behavior: fraktor_actor_typed::context::ChildBehavior,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn std::any::Any + Send>> {
    ActorContext::spawn_child(self, behavior, name)
  }

  fn stop_child(&mut self, child: &ActorRef<std::convert::Infallible>) {
    ActorContext::stop_child(self, child);
  }

  fn watch_ref(&mut self, other: &ActorRef<std::convert::Infallible>) {
    ActorContext::watch_ref(&mut self.inner, other);
  }

  fn unwatch_ref(&mut self, other: &ActorRef<std::convert::Infallible>) {
    ActorContext::unwatch_ref(&mut self.inner, other);
  }

  fn watch_ref_with(&mut self, other: &ActorRef<std::convert::Infallible>, message: Box<dyn std::any::Any + Send>) {
    if let Ok(cmd) = message.downcast::<Cmd>() {
      ActorContext::watch_ref_with(&mut self.inner, other, *cmd);
    }
  }

  fn log(&self) -> &dyn fraktor_actor_typed::logging::ActorLogger {
    ActorContext::log(&self.inner)
  }

  fn set_logger_name(&mut self, name: &str) {
    ActorContext::set_logger_name(&mut self.inner, name);
  }

  fn timer_scheduler_erased(
    &mut self,
    clone_message: fn(&(dyn std::any::Any + Send + Sync)) -> Box<dyn std::any::Any + Send>,
  ) -> Arc<dyn fraktor_actor_typed::internal::timer::TimerSchedulerImpl<Arc<dyn std::any::Any + Send + Sync>>> {
    fraktor_actor_typed::internal::context::ErasedActorContext::timer_scheduler_erased(&mut self.inner, clone_message)
  }

  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    target: &ActorRef<std::convert::Infallible>,
    payload: Box<dyn fraktor_actor_typed::context::ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    ActorContext::schedule_once_erased(&mut self.inner, delay, target, payload)
  }

  fn spawn_message_adapter_erased(
    &mut self,
    adapt: fraktor_actor_typed::context::ErasedMessageAdapter<Box<dyn std::any::Any + Send>>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn std::any::Any + Send>> {
    fraktor_actor_typed::internal::context::ErasedActorContext::spawn_message_adapter_erased(
      &mut self.inner,
      adapt,
      name,
    )
  }

  fn message_adapter_erased(
    &mut self,
    message_type: std::any::TypeId,
    message_type_name: &'static str,
    adapt: fraktor_actor_typed::context::ErasedMessageAdapter<Box<dyn std::any::Any + Send>>,
  ) -> ActorRef<Box<dyn std::any::Any + Send>> {
    fraktor_actor_typed::internal::context::ErasedActorContext::message_adapter_erased(
      &mut self.inner,
      message_type,
      message_type_name,
      adapt,
    )
  }

  fn ask_erased(&mut self, request: fraktor_actor_typed::context::AskRequest<Box<dyn std::any::Any + Send>>) {
    fraktor_actor_typed::internal::context::ErasedActorContext::ask_erased(&mut self.inner, request);
  }

  fn cancel_all_timers(&mut self) {
    ActorContext::cancel_all_timers(self);
  }

  fn now_monotonic(&self) -> Duration {
    ActorContext::now_monotonic(self)
  }

  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    ActorContext::schedule_supervisor_signal(self, delay, signal)
  }

  fn current_behavior_erased(&self) -> Option<Box<dyn std::any::Any>> {
    fraktor_actor_typed::internal::context::ErasedActorContext::current_behavior_erased(&self.inner)
  }

  fn keep_behavior_on_failure_erased(&mut self, behavior: Box<dyn std::any::Any>) -> bool {
    fraktor_actor_typed::internal::context::ErasedActorContext::keep_behavior_on_failure_erased(
      &mut self.inner,
      behavior,
    )
  }

  fn forget_behavior_on_failure(&mut self) {
    ActorContext::forget_behavior_on_failure(self);
  }

  fn take_behavior_on_failure_erased(&mut self, expected_type: std::any::TypeId) -> Option<Box<dyn std::any::Any>> {
    fraktor_actor_typed::internal::context::ErasedActorContext::take_behavior_on_failure_erased(
      &mut self.inner,
      expected_type,
    )
  }

  fn keep_nested_behavior_on_failure_erased(
    &mut self,
    nested_layers: Vec<(usize, Box<dyn std::any::Any + Send>)>,
    outer: Box<dyn std::any::Any + Send>,
  ) -> bool {
    fraktor_actor_typed::internal::context::ErasedActorContext::keep_nested_behavior_on_failure_erased(
      &mut self.inner,
      nested_layers,
      outer,
    )
  }

  fn take_nested_behavior_on_failure_erased(
    &mut self,
    expected_type: std::any::TypeId,
    expected_depth: usize,
  ) -> Option<Box<dyn std::any::Any + Send>> {
    fraktor_actor_typed::internal::context::ErasedActorContext::take_nested_behavior_on_failure_erased(
      &mut self.inner,
      expected_type,
      expected_depth,
    )
  }

  fn publish_dropped(&mut self, reason: &str) {
    ActorContext::publish_dropped(self, reason);
  }

  fn restart_stash_capacity(&self) -> usize {
    ActorContext::restart_stash_capacity(self)
  }
}

struct ReplayHarness {
  strategy_name: String,
  target_err: String,
  max_restarts: i64,
  stop_children: bool,
  catcher_enabled: bool,
  behavior: Behavior<Cmd>,
  ctx: ReplayContext,
  phase: String,
  restart_count: i64,
  stash_len: i64,
  timers_active: Arc<AtomicBool>,
  pre_restart_count: Arc<AtomicUsize>,
  start_fail_err: Arc<std::sync::Mutex<Option<String>>>,
  escalated: bool,
  child_failed_sent: bool,
  last_action: String,
}

impl ReplayHarness {
  fn init(
    strategy_name: &str,
    target_err: &str,
    max_restarts: i64,
    stop_children: bool,
    catcher_enabled: bool,
  ) -> Self {
    let timers_active = Arc::new(AtomicBool::new(false));
    let pre_restart_count = Arc::new(AtomicUsize::new(0));
    let start_fail_err: Arc<std::sync::Mutex<Option<String>>> = Arc::new(std::sync::Mutex::new(None));

    let timers_clone = Arc::clone(&timers_active);
    let pre_clone = Arc::clone(&pre_restart_count);
    let start_fail_clone = Arc::clone(&start_fail_err);

    let inner = Behaviors::try_setup(move |_ctx| {
      if let Some(err_name) = start_fail_clone.lock().unwrap().take() {
        return match err_name.as_str() {
          | "ErrA" => Err(ActorError::from(ErrA)),
          | "ErrB" => Err(ActorError::from(ErrB)),
          | other => panic!("unknown start err: {other}"),
        };
      }
      let timers_msg = Arc::clone(&timers_clone);
      let pre_sig = Arc::clone(&pre_clone);
      Ok(Behaviors::try_receive_with_signal(
        move |ctx: &mut dyn ActorContext<Cmd>, msg: Cmd| match msg {
          | Cmd::SpawnChild => {
            let _child = ctx.spawn_anonymous(Behaviors::ignore::<()>());
            Ok(Behaviors::same())
          },
          | Cmd::ArmTimer => {
            timers_msg.store(true, Ordering::SeqCst);
            Ok(Behaviors::same())
          },
          | Cmd::FailA => Err(ActorError::from(ErrA)),
          | Cmd::FailB => Err(ActorError::from(ErrB)),
          | Cmd::Ping => Ok(Behaviors::same()),
        },
        move |_ctx: &mut dyn ActorContext<Cmd>, sig: &Signal| {
          if matches!(sig, Signal::PreRestart) {
            pre_sig.fetch_add(1, Ordering::SeqCst);
          }
          Ok(Behaviors::same())
        },
      ))
    });

    let strat: SupervisorStrategy = match strategy_name {
      | "Resume" => SupervisorStrategy::resume().with_logging_enabled(false),
      | "Stop" => SupervisorStrategy::stop().with_logging_enabled(false),
      | "Restart" => {
        let mut s = SupervisorStrategy::restart()
          .with_stop_children(stop_children)
          .with_stash_capacity(2)
          .with_logging_enabled(false);
        if max_restarts >= 0 {
          s = s.with_limit(max_restarts as u32, Duration::from_secs(60));
        }
        s.into()
      },
      | "Backoff" => {
        let mut s =
          SupervisorStrategy::restart_with_backoff(Duration::from_millis(10), Duration::from_millis(100), 0.0)
            .with_stop_children(stop_children)
            .with_stash_capacity(2)
            .with_logging_enabled(false);
        if max_restarts > 0 {
          s = s.with_max_restarts(max_restarts as u32);
        }
        s.into()
      },
      | other => panic!("unknown strategy: {other}"),
    };

    let supervised = match target_err {
      | "ErrA" => Behaviors::supervise(inner).on_failure::<ErrA>(strat),
      | "ErrB" => Behaviors::supervise(inner).on_failure::<ErrB>(strat),
      | "Any" => Behaviors::supervise(inner).on_failure_any(strat),
      | other => panic!("unknown target_err: {other}"),
    };

    Self {
      strategy_name: strategy_name.to_string(),
      target_err: target_err.to_string(),
      max_restarts,
      stop_children,
      catcher_enabled,
      behavior: supervised,
      ctx: ReplayContext::new(Arc::clone(&timers_active)),
      phase: "Starting".to_string(),
      restart_count: 0,
      stash_len: 0,
      timers_active,
      pre_restart_count,
      start_fail_err,
      escalated: false,
      child_failed_sent: false,
      last_action: "init".to_string(),
    }
  }

  fn apply_action(&mut self, action: &str) {
    if action.starts_with("initWith(") {
      return;
    }
    match action {
      | "startOk" => {
        let started = self.behavior.clone().start(&mut self.ctx).expect("startOk must succeed");
        self.behavior = started.validate_as_initial();
        self.phase = "Running".to_string();
        self.last_action = "startOk".to_string();
      },
      | "spawnChild" => {
        let next = self.behavior.interpret_message(&mut self.ctx, Cmd::SpawnChild).expect("spawnChild");
        self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
        self.last_action = "spawnChild".to_string();
      },
      | "armTimer" => {
        let next = self.behavior.interpret_message(&mut self.ctx, Cmd::ArmTimer).expect("armTimer");
        self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
        self.last_action = "armTimer".to_string();
      },
      | "receiveWhileRestarting" => {
        let before_dropped = self.ctx.dropped_count;
        let next = self.behavior.interpret_message(&mut self.ctx, Cmd::Ping).expect("stash ping");
        self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
        if self.ctx.dropped_count > before_dropped {
          self.last_action = "dropOverflowMessage".to_string();
        } else {
          self.stash_len += 1;
          self.last_action = "stashMessage".to_string();
        }
      },
      | "childTerminated" => {
        let child = self.ctx.waiting_children.remove(0);
        let sig = Signal::Terminated(Terminated::new(&child));
        let next = self.behavior.interpret_signal(&mut self.ctx, &sig).expect("childTerminated");
        self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
        if self.ctx.waiting_children.is_empty() && self.ctx.scheduled_restart.is_none() {
          self.phase = "Running".to_string();
          self.stash_len = 0;
          self.last_action = "childTerminatedRestartComplete".to_string();
        } else {
          self.last_action = "childTerminated".to_string();
        }
      },
      | "scheduledRestartFired" => {
        let sig = self.ctx.scheduled_restart.take().expect("scheduled_restart must be pending");
        let next = self.behavior.interpret_supervisor_signal(&mut self.ctx, sig).expect("scheduledRestart");
        self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
        if self.ctx.waiting_children.is_empty() {
          self.phase = "Running".to_string();
          self.stash_len = 0;
          self.last_action = "scheduledRestartComplete".to_string();
        } else {
          self.last_action = "scheduledRestartWaitingChildren".to_string();
        }
      },
      | "resetBackoffCount" => {
        let sig = self.ctx.reset_signal.take().expect("reset_signal must be pending");
        let next = self.behavior.interpret_supervisor_signal(&mut self.ctx, sig).expect("resetBackoffCount");
        self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
        self.restart_count = 0;
        self.last_action = "resetBackoffCount".to_string();
      },
      | a if a.starts_with("scheduledRestartSetupFailed(") => {
        let err_name = if a.contains("\"ErrA\"") { "ErrA" } else { "ErrB" };
        *self.start_fail_err.lock().unwrap() = Some(err_name.to_string());
        let sig = self.ctx.scheduled_restart.take().expect("scheduled_restart must be pending");
        match self.behavior.interpret_supervisor_signal(&mut self.ctx, sig) {
          | Err(_) => {
            self.phase = "Stopped".to_string();
            self.escalated = true;
            self.child_failed_sent = true;
            self.timers_active.store(false, Ordering::SeqCst);
            self.last_action = "scheduledRestartSetupMismatch".to_string();
          },
          | Ok(next) if !next.is_alive() => {
            self.phase = "Failed".to_string();
            self.escalated = false;
            self.child_failed_sent = true;
            self.timers_active.store(false, Ordering::SeqCst);
            self.last_action = "scheduledRestartSetupLimitFailed".to_string();
          },
          | Ok(next) => {
            self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
            self.restart_count += 1;
            self.phase = "WaitingRestart".to_string();
            self.last_action = "scheduledRestartSetupRetry".to_string();
          },
        }
      },
      | a if a.starts_with("failOnStart(") => {
        let err_name = if a.contains("\"ErrA\"") { "ErrA" } else { "ErrB" };
        *self.start_fail_err.lock().unwrap() = Some(err_name.to_string());
        match self.behavior.clone().start(&mut self.ctx) {
          | Err(_) => {
            self.phase = "Stopped".to_string();
            self.escalated = true;
            self.child_failed_sent = true;
            self.timers_active.store(false, Ordering::SeqCst);
            self.last_action = "startFailedPropagate".to_string();
          },
          | Ok(next) if !next.is_alive() => {
            self.phase = "Failed".to_string();
            self.escalated = false;
            self.child_failed_sent = true;
            self.timers_active.store(false, Ordering::SeqCst);
            self.last_action = "startFailedStop".to_string();
          },
          | Ok(next) => {
            self.behavior = next;
            self.restart_count += 1;
            self.phase = "WaitingRestart".to_string();
            self.last_action = "startFailedPrepareRestart".to_string();
          },
        }
      },
      | a if a.starts_with("failOnMessage(") => {
        let cmd = if a.contains("\"ErrA\"") { Cmd::FailA } else { Cmd::FailB };
        let pre_before = self.pre_restart_count.load(Ordering::SeqCst);
        match self.behavior.interpret_message(&mut self.ctx, cmd) {
          | Err(_) => {
            self.phase = "Stopped".to_string();
            self.escalated = true;
            self.child_failed_sent = true;
            self.timers_active.store(false, Ordering::SeqCst);
            let matched = self.target_err == "Any"
              || (self.target_err == "ErrA" && a.contains("\"ErrA\""))
              || (self.target_err == "ErrB" && a.contains("\"ErrB\""));
            self.last_action =
              if !matched { "failMismatchEscalate".to_string() } else { "failRestartLimitEscalate".to_string() };
          },
          | Ok(next) if !next.is_alive() => {
            self.phase = "Failed".to_string();
            self.escalated = false;
            self.child_failed_sent = true;
            self.timers_active.store(false, Ordering::SeqCst);
            self.last_action = if self.strategy_name == "Backoff" {
              "failBackoffLimitFailed".to_string()
            } else {
              "failStop".to_string()
            };
          },
          | Ok(next) => {
            self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
            let pre_after = self.pre_restart_count.load(Ordering::SeqCst);
            if self.strategy_name == "Resume" {
              self.phase = "Running".to_string();
              self.last_action = "failResume".to_string();
            } else if pre_after > pre_before {
              self.restart_count += 1;
              if !self.ctx.waiting_children.is_empty() || self.ctx.scheduled_restart.is_some() {
                self.phase = "WaitingRestart".to_string();
                self.last_action = "failPrepareRestart".to_string();
              } else {
                self.phase = "Running".to_string();
                self.last_action = "failRestartImmediate".to_string();
              }
            } else {
              panic!("unexpected Ok transition without Resume or PreRestart");
            }
          },
        }
      },
      | unknown => panic!("unknown Quint action in typed_supervision trace: {unknown}"),
    }
  }

  fn observe(&self) -> Observed {
    Observed {
      strategy: self.strategy_name.clone(),
      target_err: self.target_err.clone(),
      max_restarts: self.max_restarts,
      stop_children: self.stop_children,
      catcher_enabled: self.catcher_enabled,
      phase: self.phase.clone(),
      restart_count: self.restart_count,
      waiting_children: self.ctx.waiting_children.len() as i64,
      stash_len: self.stash_len,
      dropped_count: self.ctx.dropped_count as i64,
      timers_active: self.timers_active.load(Ordering::SeqCst),
      pre_restart_count: self.pre_restart_count.load(Ordering::SeqCst) as i64,
      escalated: self.escalated,
      child_failed_sent: self.child_failed_sent,
      last_action: self.last_action.clone(),
    }
  }
}

fn replay_run(run_name: &str, rows: &[Row]) -> Result<(), String> {
  let first = rows.first().ok_or_else(|| format!("{run_name}: empty trace"))?;
  let mut harness = ReplayHarness::init(
    &first.state.strategy,
    &first.state.target_err,
    first.state.max_restarts,
    first.state.stop_children,
    first.state.catcher_enabled,
  );
  for (step_idx, row) in rows.iter().enumerate() {
    harness.apply_action(&row.action);
    let actual = harness.observe();
    if actual != row.state {
      return Err(format!("{run_name} step {step_idx} ({}): expected {:?}, got {:?}", row.action, row.state, actual));
    }
  }
  Ok(())
}

#[test]
fn typed_supervision_replays_selected_runs() {
  let traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("typed_supervision_traces.json")).expect("parse positive traces");
  assert_eq!(traces.len(), 6, "expected 6 positive runs");
  for (run_name, rows) in &traces {
    if let Err(err) = replay_run(run_name, rows) {
      panic!("positive trace diverged: {err}");
    }
  }
}

#[test]
fn typed_supervision_rejects_mismatched_type_caught_mutant() {
  let traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("typed_supervision_mismatched_type_caught_traces.json"))
      .expect("parse mutant trace");
  let rejected = traces.iter().any(|(name, rows)| replay_run(name, rows).is_err());
  assert!(rejected, "real implementation must reject mismatched_type_caught mutant");
}

#[test]
fn typed_supervision_rejects_restart_before_children_stop_mutant() {
  let traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("typed_supervision_restart_before_children_stop_traces.json"))
      .expect("parse mutant trace");
  let rejected = traces.iter().any(|(name, rows)| replay_run(name, rows).is_err());
  assert!(rejected, "real implementation must reject restart_before_children_stop mutant");
}

#[test]
fn typed_supervision_rejects_unlimited_start_restart_loops_mutant() {
  let traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("typed_supervision_unlimited_start_restart_loops_traces.json"))
      .expect("parse mutant trace");
  let rejected = traces.iter().any(|(name, rows)| replay_run(name, rows).is_err());
  assert!(rejected, "real implementation must reject unlimited_start_restart_loops mutant");
}
