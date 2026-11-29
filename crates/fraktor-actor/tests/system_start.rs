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

use core::time::Duration;
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::kernel::actor::Logging::{Error, EventSink, Info, LogEvent};
use fraktor_actor::kernel::actor::{Actor, ActorContext, DeadLetterLogLimit, DeadLetterSettings, Props, Terminated};
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::actor_system::ActorSystem;
use fraktor_actor::kernel::event::{EventClass, EventStream};
use fraktor_actor::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actors::echo_actor_props;
use fraktor_testkit::test_kit::TestProbe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};

fn stopped_echo(spec: &mut FraktorSpec) -> ActorRef {
  let actor = spec.system_mut().actor_of(echo_actor_props());
  spec.test_kit_mut().watch(&actor);
  actor.tell("PoisonPill", spec.test_actor());
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &actor);
  actor
}

#[test]
fn system_stream_already_has_an_unsubscriber() {
  let mut spec = FraktorSpec::new("DoubleInit");
  let probe = TestProbe::new(spec.system_mut());
  assert!(!spec.system().event_stream().init_unsubscriber(probe.ref_handle()));
}

fn info_probe(spec: &mut FraktorSpec) -> TestProbe {
  let probe = TestProbe::new(spec.system_mut());
  spec.system().event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Info>()).unwrap();
  probe
}

#[test]
fn default_listener_publishes_the_dead_letter_text_and_recipient_source() {
  let mut spec = FraktorSpec::new("DefaultDeadLetter");
  let actor = stopped_echo(&mut spec);
  let mut probe = info_probe(&mut spec);
  let sender = spec.test_actor();
  actor.tell(1_i32, sender.clone());
  let info: Info = probe.expect_msg_type();
  let recipient = actor.path();
  assert_eq!(info.log_source(), recipient.to_string());
  let sender = sender.path();
  let expected = format!(
    "Message [i32] from {sender} to {recipient} was not delivered. [1] dead letters encountered. \
     If this is not an expected behavior then {recipient} may have terminated unexpectedly. \
     This logging can be turned off or adjusted with configuration settings 'pekko.log-dead-letters' \
     and 'pekko.log-dead-letters-during-shutdown'."
  );
  assert_eq!(info.message(), expected);
  probe.expect_no_message(Duration::from_millis(50));
}

#[test]
fn default_listener_suspends_for_five_minutes_after_ten_messages() {
  let mut spec = FraktorSpec::new("DeadLetterLimit");
  let dead = stopped_echo(&mut spec);
  let mut probe = info_probe(&mut spec);
  for i in 0..11 {
    dead.tell(i, spec.test_actor());
  }
  for count in 1..=10 {
    let info: Info = probe.expect_msg_type();
    let suffix = if count == 10 { ", no more dead letters will be logged in next [5.000 min]" } else { "" };
    assert!(info.message().contains(&format!("[{count}] dead letters encountered{suffix}. If this is ")));
  }
  probe.expect_no_message(Duration::from_millis(50));
}

#[test]
fn terminated_subscriber_leaves_the_system_stream() {
  let mut spec = FraktorSpec::new("StopSubscriber");
  let actor = spec.system_mut().actor_of(echo_actor_props());
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(actor.clone()), EventClass::of::<i32>()).unwrap());
  spec.test_kit_mut().watch(&actor);
  actor.tell("PoisonPill", spec.test_actor());
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &actor);
  spec.system_mut().run_until_idle();
  assert!(stream.subscribe(Some(actor), EventClass::of::<i32>()).unwrap());
}

struct SubscribeOnStart {
  stream: EventStream,
  starts: Arc<AtomicUsize>,
}
impl Actor for SubscribeOnStart {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    assert!(self.stream.subscribe(Some(context.self_ref()), EventClass::of::<i32>()).unwrap());
    self.starts.fetch_add(1, Ordering::SeqCst);
  }
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<&str>() == Some(&"ping") {
      context.sender().tell("pong", context.self_ref());
    }
  }
}

#[test]
fn subscription_from_pre_start_is_watched_without_restarting_the_actor() {
  let mut spec = FraktorSpec::new("SubscribeOnStart");
  let stream = spec.system().event_stream();
  let mut errors = TestProbe::new(spec.system_mut());
  stream.subscribe(Some(errors.ref_handle()), EventClass::of::<Error>()).unwrap();
  let starts = Arc::new(AtomicUsize::new(0));
  let actor = spec.system_mut().actor_of(Props::new({
    let starts = starts.clone();
    let stream = stream.clone();
    move || SubscribeOnStart { starts: starts.clone(), stream: stream.clone() }
  }));
  actor.tell("ping", spec.test_actor());
  spec.expect_msg(&"pong");
  assert_eq!(starts.load(Ordering::SeqCst), 1);
  errors.expect_no_message(Duration::from_millis(50));
  spec.system_mut().stop(&actor);
  spec.system_mut().run_until_idle();
  assert!(stream.subscribe(Some(actor), EventClass::of::<i32>()).unwrap());
}

#[derive(Default)]
struct RecordedLogs(Mutex<Vec<String>>);
impl EventSink for RecordedLogs {
  fn publish(&self, event: &dyn LogEvent) {
    self.0.lock().unwrap().push(event.message().to_string());
  }
  fn into_any(self: Arc<Self>) -> Arc<dyn core::any::Any + Send + Sync> {
    self
  }
}

#[test]
fn termination_with_pending_mail_emits_no_dead_letter_logs() {
  let mut system = ActorSystem::new("PendingMail", Arc::new(ChannelBoundary::new()));
  let logs = Arc::new(RecordedLogs::default());
  system.set_event_sink(logs.clone());
  let actor = system.actor_of(echo_actor_props());
  let sender = system.dead_letters();
  actor.tell(1_i32, sender.clone());
  system.terminate();
  actor.tell(2_i32, sender);
  assert!(!logs.0.lock().unwrap().iter().any(|s| s.contains("dead letters encountered")));
}

#[test]
fn explicit_listener_replaces_the_default_listener() {
  let mut spec = FraktorSpec::new("ReplaceListener");
  spec.system_mut().start_dead_letter_listener(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None));
  let mut probe = info_probe(&mut spec);
  let dead = stopped_echo(&mut spec);
  dead.tell(1_i32, spec.test_actor());
  let _: Info = probe.expect_msg_type();
  probe.expect_no_message(Duration::from_millis(50));
}

#[test]
fn stream_handles_accept_subscriptions_after_termination_and_drop() {
  for terminate in [true, false] {
    let mut system = ActorSystem::new("StreamHandle", Arc::new(ChannelBoundary::new()));
    let actor = system.actor_of(echo_actor_props());
    let stream = system.event_stream();
    if terminate {
      system.terminate();
    } else {
      drop(system);
    }
    assert!(stream.subscribe(Some(actor.clone()), EventClass::of::<i32>()).unwrap());
    assert!(stream.unsubscribe(Some(actor), EventClass::of::<i32>()).unwrap());
  }
}

fn foreign_subscriber(owner: &str, publisher: &str) {
  let mut home = FraktorSpec::new(owner);
  let mut other = FraktorSpec::new(publisher);
  let stream = other.system().event_stream();
  let messages = Arc::new(Mutex::new(Vec::new()));
  let received = messages.clone();
  let collector = home.system_mut().function_ref("collector", move |_: &ActorRef, message: Message| {
    received.lock().unwrap().push(*message.downcast_ref::<i32>().unwrap());
  });
  stream.subscribe(Some(collector), EventClass::of::<i32>()).unwrap();
  stream.subscribe(Some(home.test_actor()), EventClass::of::<i32>()).unwrap();
  other.system_mut().run_until_idle();
  home.system_mut().run_until_idle();
  stream.publish(7_i32);
  assert_eq!(home.expect_msg_type::<i32>(), 7);
  assert_eq!(*messages.lock().unwrap(), [7]);
}

#[test]
fn other_system_subscribers_receive_publications() {
  foreign_subscriber("Owner", "Publisher");
}
#[test]
fn subscribers_from_another_system_with_the_same_name_receive_publications() {
  foreign_subscriber("Same", "Same");
}

#[test]
fn subscription_changes_on_another_thread_can_overlap_dispatch() {
  let mut system = ActorSystem::new("Concurrent", Arc::new(ChannelBoundary::new()));
  let actor = system.actor_of(echo_actor_props());
  let subscriber = system.function_ref("subscriber", |_: &ActorRef, _: Message| {});
  let stream = system.event_stream();
  let ready = Arc::new(Barrier::new(2));
  std::thread::scope(|scope| {
    let other = ready.clone();
    scope.spawn(move || {
      other.wait();
      for _ in 0..20_000 {
        stream.subscribe(Some(subscriber.clone()), EventClass::of::<i32>()).unwrap();
        stream.unsubscribe(Some(subscriber.clone()), EventClass::of::<i32>()).unwrap();
      }
    });
    ready.wait();
    let sender = system.dead_letters();
    for i in 0..20_000 {
      actor.tell(i, sender.clone());
      system.run_until_idle();
    }
  });
}

struct SubscribeSender(EventStream);
impl Actor for SubscribeSender {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<&str>() == Some(&"sub-sender") {
      self.0.subscribe(Some(context.sender()), EventClass::of::<i32>()).unwrap();
    }
  }
}
#[test]
fn publication_completes_a_subscribed_ask() {
  let mut spec = FraktorSpec::new("AskSubscriber");
  let stream = spec.system().event_stream();
  let actor = spec.system_mut().actor_of(Props::new(move || SubscribeSender(stream.clone())));
  let reply = actor.ask("sub-sender");
  spec.system_mut().run_until_idle();
  assert!(!reply.is_completed());
  spec.system().event_stream().publish(5_i32);
  spec.system_mut().run_until_idle();
  assert!(reply.is_completed());
}

#[test]
fn concurrent_subscribers_can_change_channels_on_the_same_stream() {
  let mut spec = FraktorSpec::new("ConcurrentSubscribers");
  let start = Barrier::new(2);
  std::thread::scope(|scope| {
    for name in ["first", "second"] {
      let subscriber = spec.system_mut().function_ref(name, |_: &ActorRef, _: Message| {});
      let stream = spec.system().event_stream();
      let start = &start;
      scope.spawn(move || {
        start.wait();
        for _ in 0..20_000 {
          assert!(stream.subscribe(Some(subscriber.clone()), EventClass::of::<i32>()).unwrap());
          assert!(stream.unsubscribe(Some(subscriber.clone()), EventClass::of::<i32>()).unwrap());
        }
      });
    }
  });
  spec.system_mut().run_until_idle();
}
