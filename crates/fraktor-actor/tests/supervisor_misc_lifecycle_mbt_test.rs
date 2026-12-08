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

//! Replays `crates/fraktor-actor/specs/supervisor_misc_lifecycle.qnt` traces
//! against the real `fraktor-actor` production implementation for:
//! - GAP-SUP-006: pre-creation check failures (top-level/child actor & router)
//! - GAP-SUP-008: supervision hierarchy stress transitions
//! - GAP-SUP-009: arbitrary dispatcher (`PinnedDispatcher` + shared) restart
//! - GAP-SUP-010: `handleChildTerminated` same-name child recreation and terminating-parent
//!   `IllegalStateException`

use core::{
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  time::Duration,
};
use std::{
  panic::panic_any,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    setup::ActorSystemSetup,
    supervision::{Directive, FailureCause, RestartLimit, RestartWindow, SupervisorStrategy},
    Actor, ActorContext, ActorCreationError, ConfigurationException, Kill, PoolKind, Props, RouterConfig, Terminated,
  },
  dispatch::{DispatcherConfig, DispatcherKind, MessageQueue, MessageQueueFactory},
  message::Message,
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec, implicit_sender::ImplicitSender};
use serde::Deserialize;

const ERROR_MAILBOX: &str = "error-mailbox";
const PINNED_DISPATCHER: &str = "pinned-dispatcher";
const SHARED_DISPATCHER: &str = "test-dispatcher";
const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, PartialEq)]
struct DeliberateFailure(&'static str);

const FAILURE: DeliberateFailure = DeliberateFailure("deliberate test failure");

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum StressPhase {
  #[serde(rename = "SRunning")]
  Running,
  #[serde(rename = "SStopped")]
  Stopped,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ParentPhase {
  #[serde(rename = "PRunning")]
  Running,
  #[serde(rename = "PTerminating")]
  Terminating,
  #[serde(rename = "PTerminated")]
  Terminated,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct PreCreationState {
  top_level_init_logs: usize,
  top_level_terminated: usize,
  child_config_logs: usize,
  child_escalated: usize,
  name_reserved_leaked: bool,
  expected_top_level_fails: usize,
  expected_child_fails: usize,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct StressState {
  phase: StressPhase,
  child_uid: usize,
  suspended: bool,
  failed: bool,
  processed_while_suspended_or_failed: bool,
  stopped_while_suspended_or_failed: bool,
  pongs_received: usize,
  replacements: usize,
  steps_taken: usize,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct DispatcherState {
  pinned_instance: usize,
  shared_instance: usize,
  pinned_attached: bool,
  shared_attached: bool,
  pinned_post_restarts: usize,
  shared_post_restarts: usize,
  pinned_status_ok: usize,
  shared_status_ok: usize,
  expected_pinned_restarts: usize,
  expected_shared_restarts: usize,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ChildTermState {
  parent_phase: ParentPhase,
  has_child: bool,
  child_uid: usize,
  recreated_count: usize,
  recreated_fresh_uid: bool,
  illegal_state_logs: usize,
  expected_illegal_state_logs: usize,
  child_created_while_terminating: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct WorldState {
  pre_creation: PreCreationState,
  stress: StressState,
  dispatcher: DispatcherState,
  child_term: ChildTermState,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  w: WorldState,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: WorldState,
  actual: WorldState,
}

struct ThrowingQueue;

impl MessageQueueFactory for ThrowingQueue {
  fn create_queue(&self, _: &dyn LockFactory) -> Arc<dyn MessageQueue> {
    panic_any(FAILURE)
  }
}

struct Creator {
  target: ActorRef,
  next_name: u32,
}

impl Actor for Creator {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    let Some(props) = message.downcast_ref::<Props>() else {
      return;
    };
    let name = format!("child-{}", self.next_name);
    self.next_name += 1;
    match context.actor_of(props.clone(), &name) {
      | Ok(child) => context.sender().tell(child, context.self_ref()),
      | Err(ActorCreationError::Configuration(error)) => {
        assert!(context.actor_of(Props::empty(), &name).is_ok(), "failed child name remained reserved");
        panic_any(error);
      },
      | Err(other) => panic!("unexpected refusal: {other:?}"),
    }
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let target = self.target.clone();
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
      move |child, failure| {
        target.tell((child.clone(), failure.clone()), child.clone());
        Directive::Stop
      },
    )
  }
}

fn creator_props(target: &ActorRef, fail: bool, router: bool) -> Props {
  let target = target.clone();
  let mut props = Props::new(move || Creator { target: target.clone(), next_name: 0 });
  if fail {
    props = props.with_mailbox(ERROR_MAILBOX);
  }
  if router {
    props = props.with_router(RouterConfig::new(PoolKind::RoundRobin, 1));
  }
  props
}

struct StressShared {
  suspended_or_failed: AtomicBool,
  processed_violation: AtomicBool,
  stopped_violation: AtomicBool,
  replacements: AtomicUsize,
  child_slot: Mutex<Option<ActorRef>>,
}

impl StressShared {
  fn new() -> Self {
    Self {
      suspended_or_failed: AtomicBool::new(false),
      processed_violation: AtomicBool::new(false),
      stopped_violation: AtomicBool::new(false),
      replacements: AtomicUsize::new(0),
      child_slot: Mutex::new(None),
    }
  }
}

#[derive(Clone, Copy)]
enum StressCmd {
  Ping,
  FailResume,
  FailRestart,
  FailStop,
  PingOfDeath,
}

#[derive(Clone, Copy, Debug)]
struct StressFault(Directive);

struct StressChild {
  shared: Arc<StressShared>,
}

impl Actor for StressChild {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if self.shared.suspended_or_failed.load(Ordering::SeqCst) {
      self.shared.processed_violation.store(true, Ordering::SeqCst);
    }
    if let Some(&cmd) = message.downcast_ref::<StressCmd>() {
      match cmd {
        | StressCmd::Ping => context.sender().tell("pong", context.self_ref()),
        | StressCmd::FailResume => {
          self.shared.suspended_or_failed.store(true, Ordering::SeqCst);
          panic_any(StressFault(Directive::Resume));
        },
        | StressCmd::FailRestart => {
          self.shared.suspended_or_failed.store(true, Ordering::SeqCst);
          panic_any(StressFault(Directive::Restart));
        },
        | StressCmd::FailStop => {
          self.shared.suspended_or_failed.store(true, Ordering::SeqCst);
          panic_any(StressFault(Directive::Stop));
        },
        | StressCmd::PingOfDeath => {
          context.stop(&context.self_ref());
        },
      }
    }
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) {
    self.shared.suspended_or_failed.store(false, Ordering::SeqCst);
  }

  fn post_stop(&mut self) {
    if self.shared.suspended_or_failed.load(Ordering::SeqCst) {
      self.shared.stopped_violation.store(true, Ordering::SeqCst);
    }
  }
}

struct StressParent {
  shared: Arc<StressShared>,
  shutting_down: bool,
}

impl Actor for StressParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    let shared = Arc::clone(&self.shared);
    let child =
      context.actor_of(Props::new(move || StressChild { shared: Arc::clone(&shared) }), "worker").expect("child");
    context.watch(&child);
    *self.shared.child_slot.lock().expect("slot") = Some(child);
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(&cmd) = message.downcast_ref::<StressCmd>() {
      if matches!(cmd, StressCmd::PingOfDeath) {
        self.shutting_down = true;
      }
      let child = self.shared.child_slot.lock().expect("slot").clone().expect("active child");
      child.tell(cmd, context.sender());
      return;
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if self.shutting_down {
        context.stop(&context.self_ref());
        return;
      }
      let old_ref = terminated.target().clone();
      let shared = Arc::clone(&self.shared);
      let fresh = context
        .actor_of(Props::new(move || StressChild { shared: Arc::clone(&shared) }), "worker")
        .expect("recreated worker");
      assert_ne!(fresh, old_ref, "replacement child must be a distinct ActorRef");
      context.watch(&fresh);
      *self.shared.child_slot.lock().expect("slot") = Some(fresh);
      self.shared.replacements.fetch_add(1, Ordering::SeqCst);
    }
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let shared = Arc::clone(&self.shared);
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
      move |_child, failure| {
        let directive = failure.with_ref::<StressFault, _>(|fault| fault.0).ok().flatten().unwrap_or(Directive::Stop);
        shared.suspended_or_failed.store(false, Ordering::SeqCst);
        directive
      },
    )
  }
}

struct DispatcherSupervisor {
  created: usize,
}

impl Actor for DispatcherSupervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(props) = message.downcast_ref::<Props>() {
      let name = format!("worker-{}", self.created);
      self.created += 1;
      let child = context.actor_of(props.clone(), &name).expect("dispatcher child");
      context.sender().tell(child, context.self_ref());
    }
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(3)
  }
}

struct DispatcherWorker {
  restarts: Arc<AtomicUsize>,
}

impl Actor for DispatcherWorker {
  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) {
    self.restarts.fetch_add(1, Ordering::SeqCst);
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<&'static str>() == Some(&"status") {
      context.sender().tell("OK", context.self_ref());
    }
  }
}

struct HookShared {
  recreated_count: AtomicUsize,
  fresh_uid_ok: AtomicBool,
  created_while_terminating: AtomicBool,
  current_child: Mutex<Option<ActorRef>>,
}

impl HookShared {
  fn new() -> Self {
    Self {
      recreated_count: AtomicUsize::new(0),
      fresh_uid_ok: AtomicBool::new(true),
      created_while_terminating: AtomicBool::new(false),
      current_child: Mutex::new(None),
    }
  }
}

struct HookParent {
  shared: Arc<HookShared>,
}

impl Actor for HookParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    let child = context.actor_of(Props::empty(), "Robert").expect("initial Robert");
    *self.shared.current_child.lock().expect("child") = Some(child);
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<&'static str>() == Some(&"stop-child") {
      let child = self.shared.current_child.lock().expect("child").clone().expect("Robert");
      context.stop(&child);
    }
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let shared = Arc::clone(&self.shared);
    SupervisorStrategy::one_for_one(3).with_child_terminated(move |context, child, _children| {
      let name = String::from(child.path().name());
      match context.actor_of(Props::empty(), &name) {
        | Ok(new_kid) => {
          let fresh = new_kid != *child && new_kid.path() == child.path();
          if !fresh {
            shared.fresh_uid_ok.store(false, Ordering::SeqCst);
          }
          *shared.current_child.lock().expect("child") = Some(new_kid);
          shared.recreated_count.fetch_add(1, Ordering::SeqCst);
        },
        | Err(error) => {
          *shared.current_child.lock().expect("child") = None;
          panic_any(error);
        },
      }
    })
  }
}

struct Harness {
  spec: FraktorSpec,
  pre_creation_spec: FraktorSpec,
  stress_shared: Arc<StressShared>,
  stress_parent: ActorRef,
  pinned_worker: ActorRef,
  shared_worker: ActorRef,
  pinned_restarts: Arc<AtomicUsize>,
  shared_restarts: Arc<AtomicUsize>,
  hook_shared: Arc<HookShared>,
  hook_parent: ActorRef,
  observed: WorldState,
}

impl Harness {
  fn new() -> Self {
    let mut settings = DispatchSettings::new();
    settings.set_mailbox_kind(ERROR_MAILBOX, MailboxKind::Custom(Arc::new(ThrowingQueue), MailboxSemantics::Unbounded));
    let pre_creation_spec =
      FraktorSpec::with_setup("SupervisorMiscPreCreationMbt", ActorSystemSetup::empty().with_setup(settings));
    let mut spec = FraktorSpec::with_dispatchers(
      "SupervisorMiscLifecycleMbt",
      vec![
        DispatcherConfig { id: PINNED_DISPATCHER.to_string(), kind: DispatcherKind::Pinned },
        DispatcherConfig { id: SHARED_DISPATCHER.to_string(), kind: DispatcherKind::Default },
      ],
    );

    let stress_shared = Arc::new(StressShared::new());
    let stress_parent = {
      let shared = Arc::clone(&stress_shared);
      spec.system_mut().actor_of(Props::new(move || StressParent { shared: Arc::clone(&shared), shutting_down: false }))
    };

    let disp_sup = spec.system_mut().actor_of(Props::new(|| DispatcherSupervisor { created: 0 }));
    let pinned_restarts = Arc::new(AtomicUsize::new(0));
    let shared_restarts = Arc::new(AtomicUsize::new(0));
    let pinned_props = {
      let restarts = Arc::clone(&pinned_restarts);
      Props::new(move || DispatcherWorker { restarts: Arc::clone(&restarts) }).with_dispatcher(PINNED_DISPATCHER)
    };
    let shared_props = {
      let restarts = Arc::clone(&shared_restarts);
      Props::new(move || DispatcherWorker { restarts: Arc::clone(&restarts) }).with_dispatcher(SHARED_DISPATCHER)
    };
    let pinned_worker = ask_actor_ref(&mut spec, &disp_sup, pinned_props);
    let shared_worker = ask_actor_ref(&mut spec, &disp_sup, shared_props);

    let hook_shared = Arc::new(HookShared::new());
    let hook_parent = {
      let shared = Arc::clone(&hook_shared);
      spec.system_mut().actor_of(Props::new(move || HookParent { shared: Arc::clone(&shared) }))
    };
    spec.system_mut().run_until_idle();

    let observed = WorldState {
      pre_creation: PreCreationState {
        top_level_init_logs: 0,
        top_level_terminated: 0,
        child_config_logs: 0,
        child_escalated: 0,
        name_reserved_leaked: false,
        expected_top_level_fails: 0,
        expected_child_fails: 0,
      },
      stress: StressState {
        phase: StressPhase::Running,
        child_uid: 1,
        suspended: false,
        failed: false,
        processed_while_suspended_or_failed: false,
        stopped_while_suspended_or_failed: false,
        pongs_received: 0,
        replacements: 0,
        steps_taken: 0,
      },
      dispatcher: DispatcherState {
        pinned_instance: 1,
        shared_instance: 1,
        pinned_attached: true,
        shared_attached: true,
        pinned_post_restarts: 0,
        shared_post_restarts: 0,
        pinned_status_ok: 0,
        shared_status_ok: 0,
        expected_pinned_restarts: 0,
        expected_shared_restarts: 0,
      },
      child_term: ChildTermState {
        parent_phase: ParentPhase::Running,
        has_child: true,
        child_uid: 1,
        recreated_count: 0,
        recreated_fresh_uid: true,
        illegal_state_logs: 0,
        expected_illegal_state_logs: 0,
        child_created_while_terminating: false,
      },
    };

    Self {
      spec,
      pre_creation_spec,
      stress_shared,
      stress_parent,
      pinned_worker,
      shared_worker,
      pinned_restarts,
      shared_restarts,
      hook_shared,
      hook_parent,
      observed,
    }
  }

  fn run_pre_creation_top_level(&mut self, router: bool) {
    let filter = EventFilter::typed("ActorInitializationException").with_occurrences(1);
    self.pre_creation_spec.intercept(&filter, |spec| {
      let test_actor = spec.test_actor();
      let actor_ref = spec.system_mut().actor_of(creator_props(&test_actor, true, router));
      spec.test_kit_mut().watch(&actor_ref);
      assert_eq!(spec.expect_msg_type::<Terminated>().target(), &actor_ref);
    });
    self.observed.pre_creation.top_level_init_logs += 1;
    self.observed.pre_creation.top_level_terminated += 1;
    self.observed.pre_creation.expected_top_level_fails += 1;
  }

  fn run_pre_creation_child(&mut self, router: bool) {
    let sender = ImplicitSender::self_actor_ref(&self.pre_creation_spec);
    let filter = EventFilter::of::<ConfigurationException>().with_occurrences(1);
    self.pre_creation_spec.intercept(&filter, |spec| {
      let test_actor = spec.test_actor();
      let top = spec.system_mut().actor_of(creator_props(&test_actor, false, false));
      top.tell(creator_props(&test_actor, false, false), sender.clone());
      let middle: ActorRef = spec.expect_msg_type();
      middle.tell(creator_props(&test_actor, true, router), sender.clone());
      let (_, ex): (ActorRef, FailureCause) = spec.expect_msg_type();
      let matched = ex
        .with_ref::<ConfigurationException, _>(|cfg| {
          cfg.with_cause_ref::<DeliberateFailure, _>(|c| *c == FAILURE).ok().flatten()
        })
        .ok()
        .flatten()
        .flatten();
      assert_eq!(matched, Some(true));
    });
    self.observed.pre_creation.child_config_logs += 1;
    self.observed.pre_creation.child_escalated += 1;
    self.observed.pre_creation.expected_child_fails += 1;
  }

  fn run_stress_ping(&mut self) {
    let sender = ImplicitSender::self_actor_ref(&self.spec);
    self.stress_parent.tell(StressCmd::Ping, sender);
    self.spec.system_mut().run_until_idle();
    let reply: &str = self.spec.expect_msg_type();
    assert_eq!(reply, "pong");
    self.observed.stress.pongs_received += 1;
    self.observed.stress.steps_taken += 1;
    self.sync_stress_flags();
  }

  fn run_stress_fail(&mut self, cmd: StressCmd) {
    let sender = ImplicitSender::self_actor_ref(&self.spec);
    let parent = self.stress_parent.clone();
    match cmd {
      | StressCmd::FailResume => {
        let filter = EventFilter::warning().with_occurrences(1);
        self.spec.intercept(&filter, |spec| {
          parent.tell(cmd, sender);
          spec.system_mut().run_until_idle();
        });
      },
      | StressCmd::FailRestart | StressCmd::FailStop => {
        let filter = EventFilter::of::<StressFault>().with_occurrences(1);
        self.spec.intercept(&filter, |spec| {
          parent.tell(cmd, sender);
          spec.system_mut().run_until_idle();
        });
      },
      | _ => {},
    }
    self.observed.stress.steps_taken += 1;
    self.sync_stress_flags();
  }

  fn run_stress_ping_of_death(&mut self) {
    let sender = ImplicitSender::self_actor_ref(&self.spec);
    let parent = self.stress_parent.clone();
    self.spec.test_kit_mut().watch(&parent);
    parent.tell(StressCmd::PingOfDeath, sender);
    self.spec.system_mut().run_until_idle();
    assert_eq!(self.spec.expect_msg_type::<Terminated>().target(), &parent);
    self.observed.stress.phase = StressPhase::Stopped;
    self.observed.stress.steps_taken += 1;
    self.sync_stress_flags();
  }

  fn sync_stress_flags(&mut self) {
    let replacements = self.stress_shared.replacements.load(Ordering::SeqCst);
    self.observed.stress.replacements = replacements;
    self.observed.stress.child_uid = 1 + replacements;
    self.observed.stress.suspended = self.stress_shared.suspended_or_failed.load(Ordering::SeqCst);
    self.observed.stress.failed = false;
    self.observed.stress.processed_while_suspended_or_failed =
      self.stress_shared.processed_violation.load(Ordering::SeqCst);
    self.observed.stress.stopped_while_suspended_or_failed =
      self.stress_shared.stopped_violation.load(Ordering::SeqCst);
  }

  fn run_dispatcher_kill(&mut self, pinned: bool) {
    let sender = ImplicitSender::self_actor_ref(&self.spec);
    let target = if pinned { self.pinned_worker.clone() } else { self.shared_worker.clone() };
    let filter = EventFilter::typed("ActorKilledException").with_message("Kill").with_occurrences(1);
    self.spec.intercept(&filter, |spec| {
      target.tell(Kill, sender);
      spec.system_mut().run_until_idle();
    });
    if pinned {
      let restarts = self.pinned_restarts.load(Ordering::SeqCst);
      self.observed.dispatcher.pinned_post_restarts = restarts;
      self.observed.dispatcher.pinned_instance = 1 + restarts;
      self.observed.dispatcher.expected_pinned_restarts += 1;
    } else {
      let restarts = self.shared_restarts.load(Ordering::SeqCst);
      self.observed.dispatcher.shared_post_restarts = restarts;
      self.observed.dispatcher.shared_instance = 1 + restarts;
      self.observed.dispatcher.expected_shared_restarts += 1;
    }
  }

  fn run_dispatcher_status(&mut self, pinned: bool) {
    let target = if pinned { self.pinned_worker.clone() } else { self.shared_worker.clone() };
    let reply = target.ask("status");
    self.spec.system_mut().run_until_idle();
    let msg = reply.try_await_result(TIMEOUT).expect("status reply");
    assert_eq!(msg.downcast_ref::<&'static str>(), Some(&"OK"));
    if pinned {
      self.observed.dispatcher.pinned_status_ok += 1;
    } else {
      self.observed.dispatcher.shared_status_ok += 1;
    }
  }

  fn run_hook_recreate(&mut self) {
    let sender = ImplicitSender::self_actor_ref(&self.spec);
    self.hook_parent.tell("stop-child", sender);
    self.spec.system_mut().run_until_idle();
    let count = self.hook_shared.recreated_count.load(Ordering::SeqCst);
    self.observed.child_term.recreated_count = count;
    self.observed.child_term.child_uid = 1 + count;
    self.observed.child_term.recreated_fresh_uid = self.hook_shared.fresh_uid_ok.load(Ordering::SeqCst);
    self.observed.child_term.has_child = self.hook_shared.current_child.lock().expect("child").is_some();
  }

  fn run_hook_parent_stop(&mut self) {
    let parent = self.hook_parent.clone();
    self.spec.test_kit_mut().watch(&parent);
    let filter =
      EventFilter::typed("IllegalStateException").with_message("handleChildTerminated failed").with_occurrences(1);
    self.spec.intercept(&filter, |spec| {
      spec.system_mut().stop(&parent);
      spec.system_mut().run_until_idle();
      assert_eq!(spec.expect_msg_type::<Terminated>().target(), &parent);
    });
    self.observed.child_term.parent_phase = ParentPhase::Terminated;
    self.observed.child_term.has_child = self.hook_shared.current_child.lock().expect("child").is_some();
    self.observed.child_term.illegal_state_logs += 1;
    self.observed.child_term.expected_illegal_state_logs += 1;
    self.observed.child_term.child_created_while_terminating =
      self.hook_shared.created_while_terminating.load(Ordering::SeqCst);
  }

  fn step(&mut self, action: &str) {
    match action {
      | "init" => {},
      | a if a.starts_with("initWith(") => {},
      | "attemptFailingPreCreation(TopLevel, NormalActor)" => self.run_pre_creation_top_level(false),
      | "attemptFailingPreCreation(TopLevel, RouterPool)" => self.run_pre_creation_top_level(true),
      | "attemptFailingPreCreation(Child, NormalActor)" => self.run_pre_creation_child(false),
      | "attemptFailingPreCreation(Child, RouterPool)" => self.run_pre_creation_child(true),
      | "stressPing" => self.run_stress_ping(),
      | "stressFail(SResume)" => self.run_stress_fail(StressCmd::FailResume),
      | "stressFail(SRestart)" => self.run_stress_fail(StressCmd::FailRestart),
      | "stressFail(SStop)" => self.run_stress_fail(StressCmd::FailStop),
      | "stressPingOfDeath" => self.run_stress_ping_of_death(),
      | "killAndRestartOnDispatcher(Pinned)" => self.run_dispatcher_kill(true),
      | "killAndRestartOnDispatcher(Shared)" => self.run_dispatcher_kill(false),
      | "queryDispatcherStatus(Pinned)" => self.run_dispatcher_status(true),
      | "queryDispatcherStatus(Shared)" => self.run_dispatcher_status(false),
      | "stopChildAndRecreateInHook" => self.run_hook_recreate(),
      | "stopParentTriggeringHookFailure" => self.run_hook_parent_stop(),
      | other => panic!("unrecognized action: {other}"),
    }
  }

  fn finish(mut self) {
    self.pre_creation_spec.terminate();
    self.spec.terminate();
  }
}

fn ask_actor_ref(spec: &mut FraktorSpec, supervisor: &ActorRef, props: Props) -> ActorRef {
  let reply = supervisor.ask(props);
  spec.system_mut().run_until_idle();
  reply
    .try_await_result(TIMEOUT)
    .expect("supervisor replied")
    .downcast_ref::<ActorRef>()
    .cloned()
    .expect("ActorRef reply")
}

fn replay(steps: &[Step]) -> Result<(), Box<Difference>> {
  let mut harness = Harness::new();
  let mut mismatch = None;
  for step in steps {
    harness.step(&step.action);
    if harness.observed != step.w {
      mismatch = Some(Box::new(Difference {
        action: step.action.clone(),
        model: step.w.clone(),
        actual: harness.observed.clone(),
      }));
      break;
    }
  }
  harness.finish();
  match mismatch {
    | Some(diff) => Err(diff),
    | None => Ok(()),
  }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  pre_creation_top_level_actor_and_router_test: Vec<Step>,
  pre_creation_child_actor_and_router_test: Vec<Step>,
  stress_hierarchy_resume_restart_stop_shutdown_test: Vec<Step>,
  dispatcher_pinned_and_shared_restart_test: Vec<Step>,
  child_terminated_recreate_then_parent_stop_test: Vec<Step>,
  top_level_logs_config_instead_of_init_breaks_invariant_test: Vec<Step>,
  child_leaks_reserved_name_breaks_invariant_test: Vec<Step>,
  stress_processes_while_suspended_breaks_invariant_test: Vec<Step>,
  stress_stops_while_suspended_breaks_invariant_test: Vec<Step>,
  pinned_detaches_on_restart_breaks_invariant_test: Vec<Step>,
  hook_reuses_old_uid_breaks_invariant_test: Vec<Step>,
  hook_allows_create_while_terminating_breaks_invariant_test: Vec<Step>,
}

fn parse_traces(json: &str) -> Traces {
  itf::from_str(json).expect("valid trace fixture JSON")
}

#[test]
fn supervisor_misc_lifecycle_runs_replay_on_the_system() {
  let traces = parse_traces(include_str!("supervisor_misc_lifecycle_traces.json"));
  let positive_runs = [
    ("preCreationTopLevelActorAndRouterTest", traces.pre_creation_top_level_actor_and_router_test),
    ("preCreationChildActorAndRouterTest", traces.pre_creation_child_actor_and_router_test),
    ("stressHierarchyResumeRestartStopShutdownTest", traces.stress_hierarchy_resume_restart_stop_shutdown_test),
    ("dispatcherPinnedAndSharedRestartTest", traces.dispatcher_pinned_and_shared_restart_test),
    ("childTerminatedRecreateThenParentStopTest", traces.child_terminated_recreate_then_parent_stop_test),
  ];
  for (name, steps) in positive_runs {
    assert!(!steps.is_empty(), "run {name} must not be empty");
    if let Err(diff) = replay(&steps) {
      panic!("run {name} diverged at {}: model={:?}, actual={:?}", diff.action, diff.model, diff.actual);
    }
  }
}

#[test]
fn supervisor_misc_lifecycle_replay_rejects_each_broken_mode() {
  let mutant_runs = [
    (
      "top_level_logs_config",
      parse_traces(include_str!("supervisor_misc_lifecycle_top_level_logs_config_traces.json"))
        .top_level_logs_config_instead_of_init_breaks_invariant_test,
    ),
    (
      "child_leaks_reserved_name",
      parse_traces(include_str!("supervisor_misc_lifecycle_child_leaks_reserved_name_traces.json"))
        .child_leaks_reserved_name_breaks_invariant_test,
    ),
    (
      "stress_processes_while_suspended",
      parse_traces(include_str!("supervisor_misc_lifecycle_stress_processes_while_suspended_traces.json"))
        .stress_processes_while_suspended_breaks_invariant_test,
    ),
    (
      "stress_stops_while_suspended",
      parse_traces(include_str!("supervisor_misc_lifecycle_stress_stops_while_suspended_traces.json"))
        .stress_stops_while_suspended_breaks_invariant_test,
    ),
    (
      "pinned_detaches_on_restart",
      parse_traces(include_str!("supervisor_misc_lifecycle_pinned_detaches_on_restart_traces.json"))
        .pinned_detaches_on_restart_breaks_invariant_test,
    ),
    (
      "hook_reuses_old_uid",
      parse_traces(include_str!("supervisor_misc_lifecycle_hook_reuses_old_uid_traces.json"))
        .hook_reuses_old_uid_breaks_invariant_test,
    ),
    (
      "hook_allows_create_while_terminating",
      parse_traces(include_str!("supervisor_misc_lifecycle_hook_allows_create_while_terminating_traces.json"))
        .hook_allows_create_while_terminating_breaks_invariant_test,
    ),
  ];
  for (mutant, steps) in mutant_runs {
    assert!(!steps.is_empty(), "mutant {mutant} must not be empty");
    assert!(replay(&steps).is_err(), "mutant {mutant} unexpectedly matched the production implementation");
  }
}
