// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/ActorRefBackpressureSinkSpec.scala` (#1898).

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_probe;
  mod actor_stream_probe;
  mod test_system;
  mod test_time;

  pub(super) use actor_probe::ActorProbe;
  pub(super) use actor_stream_probe::ActorStreamProbe;
  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::ActorRefBackpressureSink, attributes::Attributes, error::StreamError, stage_actor::StreamSupervisor,
};
use support::{ActorProbe, ActorStreamProbe, TestSystem, TestTime};

const INIT_MESSAGE: &str = "start";
const COMPLETE_MESSAGE: &str = "done";
const FAIL_MESSAGE: &str = "failed";
const ACK_MESSAGE: &str = "ack";

// ActorRefBackpressureSinkSpec.scala:33-44 — acks the init message and each element, forwards them.
struct Fw {
  target: ActorRef,
}

impl Actor for Fw {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == INIT_MESSAGE || message.is::<i32>() {
      context.sender().tell(ACK_MESSAGE, context.self_ref());
    }
    self.target.forward(message, context);
    Ok(())
  }
}

#[derive(Clone, Debug, PartialEq)]
struct TriggerAckMessage;

// ActorRefBackpressureSinkSpec.scala:48-59 — acks only when triggered.
struct Fw2 {
  target: ActorRef,
  actor_ref: Option<ActorRef>,
}

impl Actor for Fw2 {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<TriggerAckMessage>() {
      if let Some(actor_ref) = &self.actor_ref {
        actor_ref.tell(ACK_MESSAGE, context.self_ref());
      }
    } else {
      self.actor_ref = Some(context.sender());
      self.target.forward(message, context);
    }
    Ok(())
  }
}

fn sink<T: Clone + Send + Sync + 'static>(
  target: ActorRef,
  ack: Option<&'static str>,
) -> Box<ActorRefBackpressureSink<T>> {
  Box::new(ActorRefBackpressureSink::new(
    target,
    |_self_ref: &ActorRef, element: T| Message::new(element),
    |_self_ref: &ActorRef| Message::new(INIT_MESSAGE),
    ack,
    Message::new(COMPLETE_MESSAGE),
    |_error: StreamError| Message::new(FAIL_MESSAGE),
  ))
}

struct World {
  system: ActorSystem,
  supervisor: StreamSupervisor,
  test_actor: ActorProbe,
}

fn world(label: &str) -> World {
  let (mut system, supervisor) = TestSystem::start(label);
  let test_actor = ActorProbe::new(&mut system);
  World { system, supervisor, test_actor }
}

fn fw(w: &mut World) -> ActorRef {
  let target = w.test_actor.reference();
  w.system.actor_of(Props::new(move || Fw { target: target.clone() }))
}

fn fw2(w: &mut World) -> ActorRef {
  let target = w.test_actor.reference();
  w.system.actor_of(Props::new(move || Fw2 { target: target.clone(), actor_ref: None }))
}

fn buffer(size: u32) -> Attributes {
  Attributes::input_buffer(size, size).expect("valid input buffer")
}

fn trigger(target: &ActorRef) {
  target.tell(TriggerAckMessage, target.no_sender());
}

#[test]
fn send_the_elements_to_the_actor_ref() {
  let mut w = world("ActorRefBackpressureSinkSpec-send");
  let fw = fw(&mut w);
  let mut source =
    ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink::<i32>(fw, Some(ACK_MESSAGE)), &Attributes::none());
  for n in 1..=3 {
    source.expect_request().send_next(n);
  }
  source.send_complete();
  w.test_actor.expect_msg(INIT_MESSAGE);
  for n in 1..=3 {
    source.pump();
    w.test_actor.expect_msg(n);
  }
  source.pump_until(Duration::from_secs(3), |interpreter| interpreter.stage(1).is_finalized());
  w.test_actor.expect_msg(COMPLETE_MESSAGE);
}

#[test]
fn send_the_elements_to_the_actor_ref2() {
  let mut w = world("ActorRefBackpressureSinkSpec-send2");
  let fw = fw(&mut w);
  let mut probe =
    ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink::<i32>(fw, Some(ACK_MESSAGE)), &Attributes::none());
  probe.expect_request().send_next(1);
  w.test_actor.expect_msg(INIT_MESSAGE);
  probe.pump();
  w.test_actor.expect_msg(1_i32);
  probe.expect_request().send_next(2);
  probe.pump();
  w.test_actor.expect_msg(2_i32);
  probe.expect_request().send_next(3);
  probe.pump();
  w.test_actor.expect_msg(3_i32);
  probe.send_complete();
  probe.pump_until(Duration::from_secs(3), |interpreter| interpreter.stage(1).is_finalized());
  w.test_actor.expect_msg(COMPLETE_MESSAGE);
}

#[test]
fn cancel_stream_when_actor_terminates() {
  let mut w = world("ActorRefBackpressureSinkSpec-cancel");
  let fw = fw(&mut w);
  let mut publisher =
    ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink::<i32>(fw.clone(), Some(ACK_MESSAGE)), &Attributes::none());
  publisher.expect_request().send_next(1);
  w.test_actor.expect_msg(INIT_MESSAGE);
  publisher.pump();
  w.test_actor.expect_msg(1_i32);
  let other = w.system.actor_of(Props::empty());
  w.test_actor.watch(&other);
  w.system.stop(&other);
  w.test_actor.expect_terminated(&other);
  publisher.expect_request().send_next(2);
  publisher.pump();
  w.test_actor.expect_msg(2_i32);
  w.system.stop(&fw);
  publisher.expect_cancellation();
}

fn backpressure_received(ack: Option<&'static str>, label: &str) {
  let mut w = world(label);
  let fw = fw2(&mut w);
  let mut publisher =
    ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink::<i32>(fw.clone(), ack), &Attributes::none());
  w.test_actor.expect_msg(INIT_MESSAGE);
  publisher.expect_request().send_next(1);
  w.test_actor.expect_no_message(TestTime::dilated(Duration::from_millis(200)));
  trigger(&fw);
  publisher.pump_until(Duration::from_millis(200), |_| false);
  w.test_actor.expect_msg(1_i32);
  publisher.expect_request().send_next(2).expect_request().send_next(3).send_complete();
  trigger(&fw);
  publisher.pump_until(Duration::from_millis(100), |_| false);
  w.test_actor.expect_msg(2_i32);
  trigger(&fw);
  publisher.pump_until(Duration::from_millis(100), |_| false);
  w.test_actor.expect_msg(3_i32);
  trigger(&fw);
  publisher.pump_until(Duration::from_millis(100), |_| false);
  w.test_actor.expect_msg(COMPLETE_MESSAGE);
}

#[test]
fn send_message_only_when_backpressure_received() {
  backpressure_received(Some(ACK_MESSAGE), "ActorRefBackpressureSinkSpec-ack");
}

#[test]
fn send_message_only_when_backpressure_received_with_any_ack_message() {
  backpressure_received(None, "ActorRefBackpressureSinkSpec-any-ack");
}

#[test]
fn keep_on_sending_even_after_the_buffer_has_been_full() {
  let buffer_size = 16;
  let stream_element_count = buffer_size + 4;
  let mut w = world("ActorRefBackpressureSinkSpec-full");
  let fw = fw2(&mut w);
  let mut source =
    ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink::<i32>(fw.clone(), Some(ACK_MESSAGE)), &buffer(16));
  let mut next = 1;
  while next <= stream_element_count && source.try_request() {
    source.send_next(next);
    next += 1;
  }
  assert_eq!(next - 1, buffer_size, "the sink stops pulling once its buffer is full");
  w.test_actor.expect_msg(INIT_MESSAGE);
  trigger(&fw);
  for i in 1..=stream_element_count {
    source.pump_until(Duration::from_millis(50), |_| false);
    while next <= stream_element_count && source.try_request() {
      source.send_next(next);
      next += 1;
    }
    if next > stream_element_count {
      source.send_complete();
      next += 1;
    }
    w.test_actor.expect_msg(i);
    trigger(&fw);
  }
  source.pump_until(Duration::from_millis(100), |_| false);
  w.test_actor.expect_msg(COMPLETE_MESSAGE);
}

#[test]
fn work_with_one_element_buffer() {
  let mut w = world("ActorRefBackpressureSinkSpec-one");
  let fw = fw2(&mut w);
  let mut publisher =
    ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink::<i32>(fw.clone(), Some(ACK_MESSAGE)), &buffer(1));
  w.test_actor.expect_msg(INIT_MESSAGE);
  trigger(&fw);
  publisher.pump_until(Duration::from_millis(100), |_| false);
  publisher.expect_request().send_next(1);
  w.test_actor.expect_msg(1_i32);
  trigger(&fw);
  publisher.pump_until(Duration::from_millis(100), |_| false);
  w.test_actor.expect_no_message(TestTime::dilated(Duration::from_millis(200)));
  publisher.expect_request().send_next(2);
  trigger(&fw);
  publisher.pump_until(Duration::from_millis(100), |_| false);
  w.test_actor.expect_msg(2_i32);
  publisher.send_complete();
  w.test_actor.expect_msg(COMPLETE_MESSAGE);
}

#[test]
fn fail_to_materialize_with_zero_sized_input_buffer() {
  assert!(Attributes::input_buffer(0, 0).is_err(), "inputBuffer(0, 0) is rejected");
}

#[test]
fn signal_failure_on_abrupt_termination() {
  let mut w = world("ActorRefBackpressureSinkSpec-abrupt");
  let mut probe = ActorProbe::new(&mut w.system);
  let mut source = ActorStreamProbe::<String, ()>::sink(
    &w.supervisor,
    sink::<String>(probe.reference(), Some(ACK_MESSAGE)),
    &buffer(1),
  );
  probe.expect_msg(INIT_MESSAGE);
  source.shutdown();
  probe.expect_msg(FAIL_MESSAGE);
}

#[test]
fn signal_completion_after_last_message_has_been_acked() {
  let mut w = world("ActorRefBackpressureSinkSpec-last-ack");
  let mut probe = ActorProbe::new(&mut w.system);
  let mut source = ActorStreamProbe::<String, ()>::sink(
    &w.supervisor,
    sink::<String>(probe.reference(), Some(ACK_MESSAGE)),
    &buffer(1),
  );
  source.expect_request().send_next(String::from("hello world")).send_complete();
  probe.expect_msg(INIT_MESSAGE);
  probe.last_sender().tell(ACK_MESSAGE, probe.reference());
  source.pump();
  probe.expect_msg(String::from("hello world"));
  probe.expect_no_message(TestTime::dilated(Duration::from_millis(100)));
  probe.last_sender().tell(ACK_MESSAGE, probe.reference());
  source.pump();
  probe.expect_msg(COMPLETE_MESSAGE);
}

#[test]
fn an_adapter_panic_still_sends_the_failure_message() {
  let mut w = world("ActorRefBackpressureSinkSpec-adapter-panic");
  let target = w.test_actor.reference();
  let sink = Box::new(ActorRefBackpressureSink::<i32>::new(
    target,
    |_, _| panic!("message adapter panicked"),
    |_| Message::new(INIT_MESSAGE),
    Some(ACK_MESSAGE),
    Message::new(COMPLETE_MESSAGE),
    |_| Message::new(FAIL_MESSAGE),
  ));
  let mut publisher = ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink, &buffer(1));
  w.test_actor.expect_msg(INIT_MESSAGE);
  w.test_actor.last_sender().tell(ACK_MESSAGE, w.test_actor.reference());
  publisher.expect_request().send_next(1);
  w.test_actor.expect_msg(FAIL_MESSAGE);
}
