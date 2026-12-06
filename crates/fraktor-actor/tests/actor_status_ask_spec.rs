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

use core::error::Error;
use core::fmt;
use core::time::Duration;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Status};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{AskError, StatusAskError};
use fraktor_actor_kernel::kernel::timeout::Timeout;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

const ASK_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, PartialEq, Eq)]
struct TestFailure(&'static str);

impl fmt::Display for TestFailure {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl Error for TestFailure {}

#[derive(Clone, Default)]
struct Sink {
  received: Arc<Mutex<Vec<Message>>>,
}

impl Sink {
  fn record(&self, message: Message) {
    self.received.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push(message);
  }

  fn take(&self) -> Vec<Message> {
    core::mem::take(&mut self.received.lock().unwrap_or_else(|poisoned| poisoned.into_inner()))
  }
}

#[derive(Clone, Default)]
struct AskSender {
  sender: Arc<Mutex<Option<ActorRef>>>,
}

impl AskSender {
  fn set(&self, sender: &ActorRef) {
    *self.sender.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(sender.clone());
  }

  fn take(&self) -> ActorRef {
    self
      .sender
      .lock()
      .unwrap_or_else(|poisoned| poisoned.into_inner())
      .clone()
      .expect("the responder should have captured the ask sender")
  }
}

struct DelayedFailureActor;

impl Actor for DelayedFailureActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) {
    std::thread::sleep(Duration::from_millis(150));
    context.sender().tell(Status::failure(TestFailure("delayed-boom")), context.self_ref());
  }
}

fn system() -> ActorSystem {
  ActorSystem::new("ActorStatusAskSpec", Arc::new(ChannelBoundary::new()))
}

#[test]
fn status_success_carries_value_and_is_success() {
  let status = Status::success("pong");

  assert!(status.is_success());
  assert!(!status.is_failure());
  assert_eq!(status.value().and_then(|message| message.downcast_ref::<&str>()), Some(&"pong"));
  assert!(status.cause().is_none());

  let from_message = Status::success_message(Message::new(42_u32));
  assert!(from_message.is_success());
  assert_eq!(from_message.value().and_then(|message| message.downcast_ref::<u32>()), Some(&42_u32));
}

#[test]
fn status_failure_carries_typed_cause_and_is_failure() {
  let status = Status::failure(TestFailure("boom"));

  assert!(status.is_failure());
  assert!(!status.is_success());
  assert!(status.value().is_none());
  let cause = status.cause().expect("failure status must carry a cause");
  assert_eq!(cause.downcast_ref::<TestFailure>(), Some(&TestFailure("boom")));
}

#[test]
fn actor_receives_status_failure_without_unwrapping() {
  let mut spec = FraktorSpec::new("ActorReceivesStatusFailure");
  let mut probe = TestProbe::new(spec.system_mut());

  probe.ref_handle().tell(Status::failure(TestFailure("boom")), spec.system().dead_letters());

  let received = probe.expect_msg_type::<Status>();
  assert!(received.is_failure());
  assert_eq!(received.cause().and_then(|cause| cause.downcast_ref::<TestFailure>()), Some(&TestFailure("boom")));
  spec.terminate();
}

#[test]
fn ask_unwraps_status_success() {
  let mut spec = FraktorSpec::new("AskUnwrapsStatusSuccess");
  let mut probe = TestProbe::new(spec.system_mut());

  let first = probe.ref_handle().ask("ping-1");
  probe.expect_msg(&"ping-1");
  probe.last_message().sender().tell(Status::success("pong"), spec.system().dead_letters());
  let unwrapped = first.try_await_result(ASK_TIMEOUT).expect("Status::success must complete the ask");
  assert_eq!(unwrapped.downcast_ref::<&str>(), Some(&"pong"));

  let second = probe.ref_handle().ask("ping-2");
  probe.expect_msg(&"ping-2");
  probe.last_message().sender().tell(Status::success("pong-2"), spec.system().dead_letters());
  let awaited = second.await_result(ASK_TIMEOUT);
  assert_eq!(awaited.downcast_ref::<&str>(), Some(&"pong-2"));

  spec.terminate();
}

#[test]
fn ask_unwraps_status_success_only_one_level() {
  let mut spec = FraktorSpec::new("AskUnwrapsStatusSuccessOnce");
  let mut probe = TestProbe::new(spec.system_mut());

  let ask = probe.ref_handle().ask("nested");
  probe.expect_msg(&"nested");
  probe
    .last_message()
    .sender()
    .tell(Status::success(Status::failure(TestFailure("nested-boom"))), spec.system().dead_letters());

  let unwrapped = ask.try_await_result(ASK_TIMEOUT).expect("outer Status::success must unwrap only one level");
  let inner = unwrapped.downcast_ref::<Status>().expect("inner Status::failure must remain wrapped");
  assert!(inner.is_failure());
  assert_eq!(inner.cause().and_then(|cause| cause.downcast_ref::<TestFailure>()), Some(&TestFailure("nested-boom")));

  spec.terminate();
}

#[test]
fn ask_fails_with_original_cause_on_status_failure() {
  let mut spec = FraktorSpec::new("AskFailsOnStatusFailure");
  let mut probe = TestProbe::new(spec.system_mut());

  let first = probe.ref_handle().ask("fail-1");
  probe.expect_msg(&"fail-1");
  probe.last_message().sender().tell(Status::failure(TestFailure("boom")), spec.system().dead_letters());
  let error = first.try_await_result(ASK_TIMEOUT).expect_err("Status::failure must fail the ask");
  let AskError::Failed(cause) = error else {
    panic!("expected AskError::Failed, got {error:?}");
  };
  assert_eq!(cause.downcast_ref::<TestFailure>(), Some(&TestFailure("boom")));

  let second = probe.ref_handle().ask("fail-2");
  probe.expect_msg(&"fail-2");
  probe.last_message().sender().tell(Status::failure(TestFailure("boom")), spec.system().dead_letters());
  let outcome = catch_unwind(AssertUnwindSafe(|| second.await_result(ASK_TIMEOUT)));
  assert!(outcome.is_err(), "await_result must panic when the ask fails with Status::failure");

  spec.terminate();
}

#[test]
fn ask_first_status_failure_wins_over_later_reply_and_timeout() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: &ActorRef, _message: Message| captured.set(sender));

  let ask = responder.ask_with_timeout("question", Timeout::new(Duration::from_millis(60)));
  let sender = ask_sender.take();
  sender.tell(Status::failure(TestFailure("first-failure")), sender.clone());
  sender.tell("late-reply", sender.clone());

  std::thread::sleep(Duration::from_millis(90));

  let error = ask.try_await_result(Duration::ZERO).expect_err("first Status::failure must stay final");
  let AskError::Failed(cause) = error else {
    panic!("expected AskError::Failed, got {error:?}");
  };
  assert_eq!(cause.downcast_ref::<TestFailure>(), Some(&TestFailure("first-failure")));
}

#[test]
fn ask_timeout_wins_over_late_status_failure() {
  let mut system = system();
  attach_wait_driver(&system);
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: &ActorRef, _message: Message| captured.set(sender));

  let ask = responder.ask_with_timeout("question", Timeout::new(Duration::from_millis(40)));
  let sender = ask_sender.take();

  let first = ask.try_await_result(Duration::from_millis(150));
  assert!(matches!(first, Err(AskError::AskTimedOut(_))), "expected AskTimedOut, got {first:?}");

  sender.tell(Status::failure(TestFailure("late-failure")), sender.clone());

  let second = ask.try_await_result(Duration::ZERO);
  assert!(
    matches!(second, Err(AskError::AskTimedOut(_))),
    "late Status::failure must not overwrite timeout: {second:?}"
  );
}

#[test]
fn ask_status_failure_after_wait_limit_within_ask_deadline() {
  let mut system = system();
  attach_wait_driver(&system);
  let actor = system.actor_of(Props::new(|| DelayedFailureActor));
  let ask = actor.ask_with_timeout("question", Timeout::new(Duration::from_secs(2)));

  let first = ask.try_await_result(Duration::from_millis(100));
  assert!(matches!(first, Err(AskError::WaitTimedOut)), "expected WaitTimedOut, got {first:?}");
  assert!(ask.is_completed(), "the actor should have replied during the first wait");

  let second = ask.try_await_result(Duration::ZERO).expect_err("the delayed Status::failure must be available");
  let AskError::Failed(cause) = second else {
    panic!("expected AskError::Failed, got {second:?}");
  };
  assert_eq!(cause.downcast_ref::<TestFailure>(), Some(&TestFailure("delayed-boom")));
}

#[test]
fn pipe_to_unwraps_status_success_and_forwards_status_failure() {
  let mut system = system();

  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: &ActorRef, _message: Message| captured.set(sender));

  let sink = Sink::default();
  let recorder = sink.clone();
  let recipient =
    system.function_ref("recipient", move |_sender: &ActorRef, message: Message| recorder.record(message));

  let before_success = responder.ask("q-success-before");
  before_success.pipe_to(recipient.clone());
  let sender = ask_sender.take();
  sender.tell(Status::success("piped-before"), sender.clone());
  let received = sink.take();
  assert_eq!(received.len(), 1);
  assert_eq!(received[0].downcast_ref::<&str>(), Some(&"piped-before"));

  let after_success = responder.ask("q-success-after");
  let sender = ask_sender.take();
  sender.tell(Status::success("piped-after"), sender.clone());
  assert!(after_success.is_completed());
  after_success.pipe_to(recipient.clone());
  let received = sink.take();
  assert_eq!(received.len(), 1);
  assert_eq!(received[0].downcast_ref::<&str>(), Some(&"piped-after"));

  let before_failure = responder.ask("q-failure-before");
  before_failure.pipe_to(recipient.clone());
  let sender = ask_sender.take();
  sender.tell(Status::failure(TestFailure("piped-boom-before")), sender.clone());
  let received = sink.take();
  assert_eq!(received.len(), 1);
  let status = received[0].downcast_ref::<Status>().expect("pipe_to must forward Status::failure as Status");
  assert!(status.is_failure());
  assert_eq!(
    status.cause().and_then(|cause| cause.downcast_ref::<TestFailure>()),
    Some(&TestFailure("piped-boom-before"))
  );

  let after_failure = responder.ask("q-failure-after");
  let sender = ask_sender.take();
  sender.tell(Status::failure(TestFailure("piped-boom-after")), sender.clone());
  assert!(after_failure.is_completed());
  after_failure.pipe_to(recipient);
  let received = sink.take();
  assert_eq!(received.len(), 1);
  let status = received[0].downcast_ref::<Status>().expect("pipe_to must forward Status::failure as Status");
  assert!(status.is_failure());
  assert_eq!(
    status.cause().and_then(|cause| cause.downcast_ref::<TestFailure>()),
    Some(&TestFailure("piped-boom-after"))
  );
}

#[test]
fn ask_with_status_propagates_status_failure() {
  let mut spec = FraktorSpec::new("AskWithStatusPropagatesStatusFailure");
  let mut probe = TestProbe::new(spec.system_mut());

  let ask = probe.ref_handle().ask_with_status("request", Timeout::new(ASK_TIMEOUT));
  probe.expect_msg(&"request");
  probe.last_message().sender().tell(Status::failure(TestFailure("status-boom")), spec.system().dead_letters());

  let error = ask.try_await_result(ASK_TIMEOUT).expect_err("ask_with_status must propagate Status::failure");
  assert_eq!(error.to_string(), "status-boom");
  let source = error.source().expect("StatusAskError::Ask(AskError::Failed) must expose the original cause");
  assert_eq!(source.downcast_ref::<TestFailure>(), Some(&TestFailure("status-boom")));
  let StatusAskError::Ask(AskError::Failed(cause)) = error else {
    panic!("expected StatusAskError::Ask(AskError::Failed(_)), got {error:?}");
  };
  assert_eq!(cause.downcast_ref::<TestFailure>(), Some(&TestFailure("status-boom")));

  spec.terminate();
}
