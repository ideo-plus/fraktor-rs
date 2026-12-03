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

// The strategy the user guardian applies to the top-level actors (#335).
//
// These cases are not ported from a Pekko test file and are not counted in
// the ledger. They check the behaviour that design
// docs/design/issue-234-multithread-executor.md section 11.13.21 traces in
// Pekko v2.0.0 and hands to the test writer as T7, T7b, T8 (its second half),
// T10 and T12. The setup `GuardianSupervisorStrategy` is the port's
// `pekko.actor.guardian-supervisor-strategy`: Pekko creates `/user` with the
// strategy its configurator creates (`ActorRefProvider.scala:517-520`, `:534`,
// `:580`), and `/user` decides the failure of every top-level actor with it
// (`dungeon/FaultHandling.scala:305-325`). A strategy whose decider returns
// `Directive::Escalate` fails `/user` with the child's cause and ends the
// system (`dungeon/FaultHandling.scala:314`, `ActorRefProvider.scala:525-529`).
//
// Every system is built on a boundary that supplies the standard failure
// catcher, so a panic is a failure the executor decides.

use core::any::Any;
use core::time::Duration;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::sync::Mutex;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::kernel::actor::test_support::ActorHandle;
use fraktor_actor::kernel::actor::Logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor::kernel::actor_path::ActorPath;
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::actor_system::ActorSystem;
use fraktor_actor::kernel::executor::ShardBoundary;
use fraktor_actor::kernel::message::{Envelope, Message};
use fraktor_actor::kernel::setup::ActorSystemSetup;
use fraktor_actor::kernel::supervision::{
  Directive, FailureCatcher, GuardianSupervisorStrategy, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor::kernel::Clock;

const SYSTEM_NAME: &str = "Stop";
const GUARDIAN_FAILED: &str = "guardian failed, shutting down system";

type Log = Arc<Mutex<Vec<String>>>;

/// The cause's name and the message of each `Error` event the executor
/// publishes to the event sink.
#[derive(Default)]
struct ErrorSink {
  errors: Mutex<Vec<(String, String)>>,
}

impl EventSink for ErrorSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.errors.lock().unwrap().push((event.cause_name().unwrap_or("").to_string(), event.message().to_string()));
    }
  }

  fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
    self
  }
}

/// An actor that records its restarts and its stop, and fails on "die".
struct Member {
  name: &'static str,
  log: Log,
}

impl Member {
  fn record(&self, event: &str) {
    self.log.lock().unwrap().push(format!("{}:{event}", self.name));
  }
}

impl Actor for Member {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<&'static str>() == Some(&"die") {
      panic!("hello");
    }
  }

  fn pre_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &(dyn Any + Send), _message: Option<&Message>) {
    self.record("pre_restart");
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>) {
    self.record("post_restart");
  }

  fn post_stop(&mut self) {
    self.record("post_stop");
  }
}

fn member(name: &'static str, log: &Log) -> Props {
  let log = Arc::clone(log);
  Props::new(move || Member { name, log: Arc::clone(&log) })
}

fn new_log() -> Log {
  Arc::new(Mutex::new(Vec::new()))
}

fn entries(log: &Log) -> Vec<String> {
  log.lock().unwrap().clone()
}

fn counted(log: &Log, entry: &str) -> usize {
  log.lock().unwrap().iter().filter(|seen| seen.as_str() == entry).count()
}

/// The system of a case, with the `/user` strategy that `create` creates and
/// the failure catcher that `boundary` supplies.
fn system_with<F>(boundary: Arc<dyn ShardBoundary>, create: F) -> ActorSystem
where
  F: Fn() -> SupervisorStrategy + Send + Sync + 'static,
{
  let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(create));
  ActorSystem::with_setup(SYSTEM_NAME, boundary, setup)
}

fn system(create: impl Fn() -> SupervisorStrategy + Send + Sync + 'static) -> ActorSystem {
  system_with(Arc::new(ChannelBoundary::new()), create)
}

fn user_guardian(system: &ActorSystem) -> ActorRef {
  let path =
    ActorPath::from_string(&format!("pekko://{SYSTEM_NAME}")).expect("the root path parses").with_child("user");
  system.resolve_actor_ref(&path)
}

/// A `/user` strategy that escalates every failure.
fn escalating_strategy() -> SupervisorStrategy {
  SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Escalate)
}

/// The windowed `/user` strategy of T7b.
fn windowed_strategy() -> SupervisorStrategy {
  SupervisorStrategy::one_for_one_with_window(RestartLimit::new(1), RestartWindow::Within(Duration::from_secs(1)))
}

/// A boundary that carries envelopes and supplies the failure catcher as the
/// standard channel boundary does, and has no monotonic time.
struct ClocklessBoundary {
  transport: ChannelBoundary,
}

impl ShardBoundary for ClocklessBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    None
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.transport.failure_catcher()
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn close(&self) {
    self.transport.close();
  }
}

struct FixedClock;

impl Clock for FixedClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

fn panic_text(payload: &(dyn Any + Send)) -> String {
  payload
    .downcast_ref::<&'static str>()
    .map(|text| (*text).to_string())
    .or_else(|| payload.downcast_ref::<String>().cloned())
    .unwrap_or_default()
}

// T7: a top-level actor is decided by the `/user` strategy, here a
// one-for-one strategy that restarts once.
#[test]
fn a_top_level_actor_is_restarted_and_then_stopped_by_the_user_guardian_strategy() {
  let log = new_log();
  let mut system = system(|| SupervisorStrategy::one_for_one(1));
  let a = system.actor_of_named(member("a", &log), "a").expect("a is started");
  system.run_until_idle();

  a.tell("die", system.dead_letters());
  system.run_until_idle();
  assert_eq!(entries(&log), ["a:pre_restart", "a:post_restart"], "the first failure did not restart a");

  a.tell("die", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&a), "the second failure did not stop a: {:?}", entries(&log));
  assert_eq!(entries(&log), ["a:pre_restart", "a:post_restart", "a:post_stop"]);
  assert!(!system.is_terminated(), "the system ended after a top-level actor was stopped");
}

// T7b (1): a windowed `/user` strategy needs a clock when a top-level actor
// is started, not when the system is built (design 11.13.21, decision 4).
#[test]
fn a_windowed_user_guardian_strategy_without_a_clock_refuses_the_top_level_actor() {
  let log = new_log();
  let boundary = Arc::new(ClocklessBoundary { transport: ChannelBoundary::new() });
  // Building the system must not panic.
  let mut system = system_with(boundary, windowed_strategy);

  let started = catch_unwind(AssertUnwindSafe(|| system.try_actor_of(member("a", &log), Some("a"))));
  match started {
    | Ok(_) => panic!("a top-level actor was started under a windowed /user strategy without a clock"),
    | Err(payload) => assert!(
      panic_text(payload.as_ref()).contains("a finite restart window needs a monotonic clock"),
      "the panic is not the missing clock: {:?}",
      panic_text(payload.as_ref())
    ),
  }
}

// T7b (2): the same system takes the top-level actor once a clock is set
// after it is built and before the actor is started.
#[test]
fn a_windowed_user_guardian_strategy_with_a_clock_set_after_the_system_takes_the_top_level_actor() {
  let log = new_log();
  let boundary = Arc::new(ClocklessBoundary { transport: ChannelBoundary::new() });
  let mut system = system_with(boundary, windowed_strategy);
  system.set_clock(Arc::new(FixedClock));

  let a = system.try_actor_of(member("a", &log), Some("a")).expect("a is started");
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&a));
}

#[test]
fn weak_child_creation_under_a_windowed_user_guardian_requires_a_clock() {
  let boundary = Arc::new(ClocklessBoundary { transport: ChannelBoundary::new() });
  let mut system = system_with(boundary, windowed_strategy);
  let guardian = user_guardian(&system);
  let weak = system.downgrade();
  let spawn = || weak.try_spawn_child(&guardian, Props::empty(), Some("child"), SupervisorStrategy::default_strategy());

  let failure = catch_unwind(AssertUnwindSafe(spawn)).expect_err("weak child creation accepted a missing clock");
  assert_eq!(panic_text(failure.as_ref()), "a finite restart window needs a monotonic clock");

  system.set_clock(Arc::new(FixedClock));
  let child = spawn().expect("weak child creation succeeds with a clock");
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&child));
}

#[test]
fn test_actor_creation_under_a_windowed_user_guardian_requires_a_clock() {
  let boundary = Arc::new(ClocklessBoundary { transport: ChannelBoundary::new() });
  let mut system = system_with(boundary, windowed_strategy);
  let weak = system.downgrade();
  let handle = ActorHandle::new();
  let spawn = || weak.try_spawn_test_actor(None, Props::empty(), Some("child"), handle.clone());

  let failure = catch_unwind(AssertUnwindSafe(spawn)).expect_err("test actor creation accepted a missing clock");
  assert_eq!(panic_text(failure.as_ref()), "a finite restart window needs a monotonic clock");

  system.set_clock(Arc::new(FixedClock));
  spawn().expect("test actor creation succeeds with a clock");
  system.run_until_idle();
  assert!(handle.has_started());
}

// T8 (second half): a child started under `/user` with a stopping strategy
// is decided by the `/user` strategy's decider (rule 3 (b) of design
// 11.13.4); when that decider escalates, `/user` fails and the system ends.
// The first half, where the `/user` strategy is the default, is in
// `guardian_failure_test.rs`.
#[test]
fn a_child_of_the_user_guardian_under_an_escalating_user_strategy_ends_the_system() {
  let log = new_log();
  let mut system = system(escalating_strategy);
  let guardian = user_guardian(&system);
  let x =
    system.downgrade().spawn_child(&guardian, member("x", &log), Some("x"), SupervisorStrategy::stopping_strategy());
  system.run_until_idle();

  x.tell("die", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated(), "the system did not end after /user escalated: {:?}", entries(&log));
  assert_eq!(entries(&log), ["x:post_stop"]);
}

// T10: an all-for-one `/user` strategy takes every top-level actor as a
// sibling, the unnamed child of `/user` among them, and counts each
// sibling's restarts on its own record (design 11.13.21, decisions 3 and 6).
// The order of the restarts is not checked: Pekko runs them on each
// sibling's own dispatcher.
#[test]
fn an_all_for_one_user_guardian_strategy_restarts_and_then_stops_every_top_level_actor() {
  let log = new_log();
  let mut system = system(|| SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded));
  let a = system.try_actor_of(member("a", &log), Some("a")).expect("a is started");
  let c = system.try_actor_of(member("c", &log), Some("c")).expect("c is started");
  let guardian = user_guardian(&system);
  let e = system.downgrade().spawn_child(&guardian, member("e", &log), None, SupervisorStrategy::default_strategy());
  system.run_until_idle();

  a.tell("die", system.dead_letters());
  system.run_until_idle();
  for name in ["a", "c", "e"] {
    assert_eq!(counted(&log, &format!("{name}:pre_restart")), 1, "{name} was not restarted once: {:?}", entries(&log));
    assert_eq!(counted(&log, &format!("{name}:post_restart")), 1, "{name} was not restarted once: {:?}", entries(&log));
  }

  e.tell("die", system.dead_letters());
  system.run_until_idle();
  for (name, actor) in [("a", &a), ("c", &c), ("e", &e)] {
    assert_eq!(counted(&log, &format!("{name}:post_stop")), 1, "{name} was not stopped once: {:?}", entries(&log));
    assert!(system.is_actor_terminated(actor), "{name} is still running");
  }
  assert!(!system.is_terminated(), "the system ended after the top-level actors were stopped");
}

// T10 keeps its reach to the `/user` strategy: a child started under `/user`
// with an all-for-one strategy of its own, under the default one-for-one
// `/user` strategy, takes as siblings only the children in the table of
// `/user`, as on main, and not every top-level actor. Pekko has no strategy
// given at the start (design 11.13.4, rule 3), and its default one-for-one
// `/user` restarts no unrelated top-level actor. Probe p8 of the review of
// the #335 implementation (review-335-impl.md, finding 5).
#[test]
fn a_started_all_for_one_strategy_under_the_default_user_guardian_strategy_restarts_no_unrelated_top_level_actor() {
  let log = new_log();
  let mut system = system(SupervisorStrategy::default_strategy);
  let a = system.try_actor_of(member("a", &log), Some("a")).expect("a is started");
  let guardian = user_guardian(&system);
  let x = system.downgrade().spawn_child(
    &guardian,
    member("x", &log),
    Some("x"),
    SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded),
  );
  system.run_until_idle();

  x.tell("die", system.dead_letters());
  system.run_until_idle();

  assert_eq!(entries(&log), ["x:pre_restart", "x:post_restart"], "an unrelated top-level actor was restarted");
  assert!(!system.is_actor_terminated(&a), "a was stopped");
  assert!(!system.is_actor_terminated(&x), "x was stopped");
  assert!(!system.is_terminated(), "the system ended after x was restarted");
}

/// An actor whose start fails.
struct FailingStart;

impl Actor for FailingStart {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}

  fn pre_start(&mut self, _context: &mut ActorContext<'_>) {
    panic!("start failure");
  }
}

/// On "go", starts the top-level actor `x` whose start fails, keeps its
/// handle, and then fails.
struct Starter {
  started: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for Starter {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<&'static str>() == Some(&"go") {
      let x = context
        .try_spawn_test_actor(None, Props::new(|| FailingStart), Some("x"), ActorHandle::new())
        .expect("x is started");
      *self.started.lock().unwrap() = Some(x);
      panic!("hello");
    }
  }
}

// T12: a top-level actor whose start fails after `/user` has gone down is
// not decided (design 11.13.21, decision 2): its failure is neither logged
// nor makes `/user` fail a second time, and it is stopped with the others.
#[test]
fn a_start_failure_under_the_user_guardian_going_down_is_not_decided() {
  let mut system = system(escalating_strategy);
  let sink = Arc::new(ErrorSink::default());
  system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);
  let started = Arc::new(Mutex::new(None));
  let kept = Arc::clone(&started);
  let t = system.actor_of_named(Props::new(move || Starter { started: Arc::clone(&kept) }), "t").expect("t is started");
  system.run_until_idle();

  t.tell("go", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated(), "the system did not end after /user escalated");
  let errors = sink.errors.lock().unwrap().clone();
  let start_failures = errors.iter().filter(|(cause, _)| cause == "ActorInitializationException").count();
  let guardian_failures = errors.iter().filter(|(_, message)| message == GUARDIAN_FAILED).count();
  assert_eq!(start_failures, 0, "the start failure of x was decided: {errors:?}");
  assert_eq!(guardian_failures, 1, "/user did not fail exactly once: {errors:?}");
  let x = started.lock().unwrap().clone().expect("t started x");
  assert!(system.is_actor_terminated(&x), "x was left running");
}

#[test]
fn an_all_for_one_user_guardian_strategy_without_a_limit_or_window_restarts_top_level_actors_without_limit() {
  let log = new_log();
  let mut system =
    system(|| SupervisorStrategy::all_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded));
  let a = system.try_actor_of(member("a", &log), Some("a")).expect("a is started");
  let c = system.try_actor_of(member("c", &log), Some("c")).expect("c is started");
  system.run_until_idle();

  for round in 1..=5 {
    a.tell("die", system.dead_letters());
    system.run_until_idle();
    for (name, actor) in [("a", &a), ("c", &c)] {
      assert_eq!(counted(&log, &format!("{name}:post_restart")), round, "{name} did not restart in round {round}");
      assert!(!system.is_actor_terminated(actor), "{name} was stopped in round {round}");
    }
  }
  assert!(!system.is_terminated(), "the system ended under an unlimited all-for-one guardian strategy");
}
