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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala
//   actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala
//   actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala

use core::any::Any;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::task::{Wake, Waker};
use std::thread;

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary, TerminationWaitError};
use fraktor_actor::kernel::actor::{Actor, ActorContext, Kill, Props, Terminated};
use fraktor_actor::kernel::actor_path::ActorPath;
use fraktor_actor::kernel::actor_system::{ActorSystem, TerminationFailure, TerminationFuture};
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::setup::ActorSystemSetup;
use fraktor_actor::kernel::supervision::{GuardianSupervisorStrategy, SupervisorStrategy};

const SYSTEM_NAME: &str = "TerminationSpec";
const POISON_PILL: &str = "PoisonPill";

struct DyingActor;

impl Actor for DyingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<&'static str>() == Some(&"die") {
      panic!("hello");
    }
  }
}

struct IdleActor;

impl Actor for IdleActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

struct CountingWaker {
  wakes: AtomicUsize,
}

impl Wake for CountingWaker {
  fn wake(self: Arc<Self>) {
    self.wakes.fetch_add(1, Ordering::SeqCst);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.wakes.fetch_add(1, Ordering::SeqCst);
  }
}

fn new_system(setup: ActorSystemSetup) -> ActorSystem {
  ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup)
}

fn path(elements: &[&str]) -> ActorPath {
  let mut p = ActorPath::from_string(&format!("pekko://{SYSTEM_NAME}")).expect("root path parses");
  for element in elements {
    p = p.with_child(element);
  }
  p
}

fn root_path() -> ActorPath {
  path(&[])
}

fn tell_guardian<M: Any + Send + Sync>(system: &ActorSystem, elements: &[&str], message: M) {
  let selection = system.actor_selection(&path(elements));
  selection.tell(message, system.dead_letters());
}

fn assert_root_terminated(terminated: &Terminated) {
  assert_eq!(terminated.target().path(), root_path());
  assert!(terminated.existence_confirmed());
  assert!(terminated.address_terminated());
}

fn assert_killed_root_failure(failure: &TerminationFailure) {
  assert_eq!(failure.cause_name(), "ActorKilledException");
  assert_eq!(failure.message(), "Kill");
}

#[test]
fn when_terminated_is_incomplete_while_system_is_running() {
  let mut system = new_system(ActorSystemSetup::empty());
  let future: TerminationFuture = system.when_terminated();

  assert!(!future.is_completed());
  assert_eq!(future.result(), None);

  system.terminate();
}

#[test]
fn terminate_and_when_terminated_complete_with_root_guardian_terminated() {
  let mut system = new_system(ActorSystemSetup::empty());
  let before = system.when_terminated();
  let returned = system.terminate();
  let after = system.when_terminated();

  assert!(before.is_completed());
  assert!(returned.is_completed());
  assert!(after.is_completed());

  let from_before = before.result().expect("completed").expect("normal termination succeeds");
  let from_returned = returned.result().expect("completed").expect("normal termination succeeds");
  let from_after = after.result().expect("completed").expect("normal termination succeeds");

  assert_root_terminated(&from_before);
  assert_root_terminated(&from_returned);
  assert_root_terminated(&from_after);
  assert_eq!(from_before, from_returned);
  assert_eq!(from_returned, from_after);
}

#[test]
fn second_terminate_call_is_idempotent_and_returns_same_terminated() {
  let mut system = new_system(ActorSystemSetup::empty());
  let first = system.terminate();
  let second = system.terminate();

  let first_result = first.result().expect("first completed").expect("first succeeds");
  let second_result = second.result().expect("second completed").expect("second succeeds");

  assert_root_terminated(&first_result);
  assert_root_terminated(&second_result);
  assert_eq!(first_result, second_result);
}

#[test]
fn drop_completes_when_terminated_acquired_before_scope_exit() {
  let future = {
    let system = new_system(ActorSystemSetup::empty());
    let f = system.when_terminated();
    assert!(!f.is_completed());
    f
  };

  assert!(future.is_completed());
  let terminated = future.result().expect("completed on drop").expect("drop terminates cleanly");
  assert_root_terminated(&terminated);
}

#[test]
fn user_guardian_kill_completes_when_terminated_with_ok() {
  let mut system = new_system(ActorSystemSetup::empty());
  let future = system.when_terminated();

  tell_guardian(&system, &["user"], Kill);
  system.run_until_idle();

  assert!(system.is_terminated());
  assert!(future.is_completed());
  let terminated = future.result().expect("completed").expect("/user Kill completes with Ok(Terminated)");
  assert_root_terminated(&terminated);
}

#[test]
fn user_guardian_escalation_completes_when_terminated_with_ok() {
  let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(|| {
    SupervisorStrategy::default_strategy().with_decider(|_, _| panic!("hello"))
  }));
  let mut system = new_system(setup);
  let future = system.when_terminated();
  let child = system.actor_of(Props::new(|| DyingActor));

  child.tell("die", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated());
  assert!(future.is_completed());
  let terminated = future.result().expect("completed").expect("/user escalation completes with Ok(Terminated)");
  assert_root_terminated(&terminated);
}

#[test]
fn system_guardian_kill_and_guardian_poison_pills_complete_with_ok() {
  let mut system_kill = new_system(ActorSystemSetup::empty());
  let future_system_kill = system_kill.when_terminated();
  tell_guardian(&system_kill, &["system"], Kill);
  system_kill.run_until_idle();
  let terminated_system_kill =
    future_system_kill.result().expect("completed").expect("/system Kill completes with Ok(Terminated)");
  assert_root_terminated(&terminated_system_kill);

  let mut user_pill = new_system(ActorSystemSetup::empty());
  let future_user_pill = user_pill.when_terminated();
  tell_guardian(&user_pill, &["user"], POISON_PILL);
  user_pill.run_until_idle();
  let terminated_user_pill =
    future_user_pill.result().expect("completed").expect("/user PoisonPill completes with Ok(Terminated)");
  assert_root_terminated(&terminated_user_pill);

  let mut root_pill = new_system(ActorSystemSetup::empty());
  let future_root_pill = root_pill.when_terminated();
  tell_guardian(&root_pill, &[], POISON_PILL);
  root_pill.run_until_idle();
  let terminated_root_pill =
    future_root_pill.result().expect("completed").expect("root PoisonPill completes with Ok(Terminated)");
  assert_root_terminated(&terminated_root_pill);
}

#[test]
fn root_guardian_kill_completes_when_terminated_with_failure() {
  let mut system = new_system(ActorSystemSetup::empty());
  system.actor_of_named(Props::new(|| IdleActor), "a").expect("actor starts");
  system.run_until_idle();

  let future = system.when_terminated();
  tell_guardian(&system, &[], Kill);
  system.run_until_idle();

  assert!(system.is_terminated());
  assert!(future.is_completed());
  let failure = future.result().expect("completed").expect_err("root Kill must fail TerminationFuture");
  assert_killed_root_failure(&failure);
}

#[test]
fn terminate_after_root_failure_preserves_initial_termination_failure() {
  let mut system = new_system(ActorSystemSetup::empty());
  system.actor_of_named(Props::new(|| IdleActor), "a").expect("actor starts");
  system.run_until_idle();

  let future = system.when_terminated();
  tell_guardian(&system, &[], Kill);
  assert!(system.run_one(), "Kill to root guardian was delivered");
  assert!(!system.is_terminated(), "system is still shutting down before top-level actors stop");
  assert!(!future.is_completed(), "future completes only after shutdown finishes");

  let from_terminate = system.terminate();

  assert!(future.is_completed());
  assert!(from_terminate.is_completed());
  let failure_before = future.result().expect("completed").expect_err("root failure must not be overwritten by Ok");
  let failure_after =
    from_terminate.result().expect("completed").expect_err("terminate() must return the recorded root failure");
  assert_killed_root_failure(&failure_before);
  assert_eq!(failure_before, failure_after);
}

#[test]
fn future_poll_registers_waker_and_wakes_on_completion() {
  let mut system = new_system(ActorSystemSetup::empty());
  let mut future = system.when_terminated();
  let counter = Arc::new(CountingWaker { wakes: AtomicUsize::new(0) });
  let waker = Waker::from(Arc::clone(&counter));
  let mut cx = Context::from_waker(&waker);

  assert!(matches!(Pin::new(&mut future).poll(&mut cx), Poll::Pending));
  assert_eq!(counter.wakes.load(Ordering::SeqCst), 0);

  system.terminate();

  assert!(counter.wakes.load(Ordering::SeqCst) >= 1, "registered waker must be woken on completion");
  match Pin::new(&mut future).poll(&mut cx) {
    | Poll::Ready(Ok(terminated)) => assert_root_terminated(&terminated),
    | Poll::Ready(Err(failure)) => panic!("unexpected termination failure: {failure}"),
    | Poll::Pending => panic!("completed future must return Poll::Ready"),
  }
}

#[test]
fn blocking_wait_times_out_when_running_and_completes_across_threads() {
  let mut system = new_system(ActorSystemSetup::empty());
  let future = system.when_terminated();

  assert_eq!(future.try_await_result(Duration::from_millis(20)), Err(TerminationWaitError::WaitTimedOut));

  let (ready_tx, ready_rx) = mpsc::channel();
  let waiter_future = future.clone();
  let handle = thread::spawn(move || {
    ready_tx.send(()).expect("signal waiter ready");
    waiter_future.await_result(Duration::from_secs(2))
  });

  ready_rx.recv_timeout(Duration::from_secs(1)).expect("waiter thread started");
  system.terminate();

  let terminated = handle.join().expect("waiter thread joined").expect("normal termination succeeds");
  assert_root_terminated(&terminated);
}

#[test]
fn blocking_wait_drives_system_via_wait_driver_for_success_and_root_failure() {
  let ok_system = new_system(ActorSystemSetup::empty());
  attach_wait_driver(&ok_system);
  let ok_future = ok_system.when_terminated();
  tell_guardian(&ok_system, &["user"], Kill);

  let ok_terminated = ok_future
    .try_await_result(Duration::from_secs(2))
    .expect("wait driver drives termination within limit")
    .expect("/user Kill completes with Ok");
  assert_root_terminated(&ok_terminated);

  let fail_system = new_system(ActorSystemSetup::empty());
  attach_wait_driver(&fail_system);
  let fail_future = fail_system.when_terminated();
  tell_guardian(&fail_system, &[], Kill);

  let failure = fail_future
    .await_result(Duration::from_secs(2))
    .expect_err("root Kill returns Err(TerminationFailure) from await_result");
  assert_killed_root_failure(&failure);
}

#[test]
fn when_terminated_completes_even_when_termination_callback_panics_without_catcher() {
  let mut system = ActorSystem::without_failure_catcher(SYSTEM_NAME, Arc::new(ChannelBoundary::new()));
  let future = system.when_terminated();
  system
    .register_on_termination(|| {
      panic!("termination callback boom");
    })
    .expect("live system accepts termination callback");

  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    system.terminate();
  }));

  assert!(outcome.is_err(), "panic must propagate when no FailureCatcher is installed");
  assert!(future.is_completed(), "when_terminated must still complete after callback unwind");
  let terminated = future.result().expect("completed after unwind").expect("normal termination succeeds");
  assert_root_terminated(&terminated);
}
