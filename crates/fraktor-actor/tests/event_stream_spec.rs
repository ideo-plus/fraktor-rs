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
//   actor-tests/src/test/scala/org/apache/pekko/event/EventStreamSpec.scala
// First ported from v1.7.1 (SHA 9a54d1294c3ac7821bbed3c940769c3d5027d1ff).
// v2.0.0 adds the case "remove one unrelated subscription or all subscriptions
// for the same actor" (upstream 25f8b12436, #3658).
//
// The original file holds one suite of 18 cases. The port keeps every case and
// its name, and it keeps the class hierarchy (A, B2, B3, C) and the trait
// hierarchy (T, AT, ATT, BT, BTT, CC, CCATBT) the original declares. Rust has
// no run-time class hierarchy, so each case declares the super-type relation
// explicitly on the stream before it subscribes: Pekko reads the relation from
// `Class.isAssignableFrom`, the port from the declared subclasses.
//
// Five differences need a note:
//   * The original names loggers, the log level, and the unhandled-message
//     switch in configuration text. The goal does not read configuration text,
//     so the port passes the same choices programmatically: the loggers and the
//     level go to `start_default_loggers`, the unhandled forwarder is started by
//     `start_unhandled_message_forwarder`, and the debug flag is the second
//     argument of `EventStream::new`.
//   * The two null cases (subscribe and unsubscribe) pass `None`, which is the
//     owner decision that maps Scala's `null` to `Option`; the rejection is the
//     `NullSubscriber` whose message is "subscriber is null".
//   * Cases 13 to 17 reach the stream as `sys.eventStream` of a freshly started
//     system, whose start-up already ran the unsubscriber with the configured
//     debug flag. The port has no way to turn on the debug flag of a system's
//     stream (decision D4 of the #431 and #441 design), so cases 13, 14, 16 and
//     17 build `EventStream::new(<system>, true)` and call `start_unsubscriber`
//     themselves; the state those cases observe is the same.
//   * Case 14 uses an actor of the same system as the stream. Pekko watches
//     across systems; the port's `watch` is limited to one system, which is the
//     documented limit of the port, and the case only asks that a subscriber
//     which is already terminated is unsubscribed at once.
//   * `within` runs its body with the waits clamped to the time that is left, so
//     the final `expectNoMessage()` inside it checks up to the end of the scope,
//     as Pekko's `remainingOrDefault` does.
//
// Two helpers stand in for original helpers: `expect_msg_all_of` cannot be
// ported as value equality over heterogeneous messages, so case 4 takes both
// messages with `receive_n` and looks each one up by type; and
// `expectMsgType[AT]` cannot downcast to a declared parent in Rust, so the
// cases assert the concrete event the message carries (`CCATBT`), which is the
// value the original's cast yields.

use core::any::Any;
use core::time::Duration;

use fraktor_actor::kernel::actor::Logging::{
  Debug, Error, Info, InitializeLogger, LogClass, LogEvent, LogLevel, LogPublisher, LoggerInitialized, Warning,
};
use fraktor_actor::kernel::actor::{
  Actor, ActorContext, DeadLetterLogLimit, DeadLetterSettings, PoolKind, Props, RouterConfig, UnhandledMessage,
};
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::event::{EventClass, EventStream};
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::supervision::SupervisorStrategy;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::implicit_sender::ImplicitSender;
use fraktor_testkit::test_actor_ref::TestActorRef;
use fraktor_testkit::test_kit::TestProbe;

// Pekko's argument-less expects use `single-expect-default`; the port spells
// that wait out.
fn default_timeout() -> Duration {
  Duration::from_secs(3)
}

fn one_second() -> Duration {
  Duration::from_secs(1)
}

fn poll_interval() -> Duration {
  Duration::from_millis(100)
}

// Original: `EventStreamSpec.M(i: Int)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct M(i32);

// Original: `EventStreamSpec.SetTarget(ref: ActorRef)`.
//
// The field is called `target` because `ref` is a Rust keyword.
#[derive(Clone, Debug, PartialEq, Eq)]
struct SetTarget {
  target: ActorRef,
}

// Original: `EventStreamSpec.MyLog`. The logger subscribes to `SetTarget` and
// `UnhandledMessage` when it is initialized, answers "OK" when it learns where
// to forward, and forwards every log event and unhandled message to that
// destination.
//
// Pekko starts the destination at `context.system.deadLetters`; nothing is
// forwarded before `SetTarget` arrives, so the port keeps no destination until
// then.
struct MyLog {
  destination: Option<ActorRef>,
}

impl MyLog {
  fn new() -> Self {
    Self { destination: None }
  }
}

impl Actor for MyLog {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(initialize) = message.downcast_ref::<InitializeLogger>() {
      let bus = initialize.bus();
      bus.subscribe(Some(context.self_ref()), EventClass::of::<SetTarget>()).expect("the logger is not null");
      bus.subscribe(Some(context.self_ref()), EventClass::of::<UnhandledMessage>()).expect("the logger is not null");
      let sender = context.sender();
      context.tell(&sender, LoggerInitialized);
      return;
    }
    if let Some(set_target) = message.downcast_ref::<SetTarget>() {
      self.destination = Some(set_target.target.clone());
      let target = set_target.target.clone();
      context.tell(&target, Message::new("OK"));
      return;
    }
    if message.is::<Debug>()
      || message.is::<Info>()
      || message.is::<Warning>()
      || message.is::<Error>()
      || message.is::<UnhandledMessage>()
    {
      if let Some(destination) = self.destination.clone() {
        context.tell(&destination, message);
      }
    }
  }
}

// Original: the actor of case 13 that forwards every message to a probe.
struct ForwardToProbe {
  target: ActorRef,
}

impl ForwardToProbe {
  fn new(target: ActorRef) -> Self {
    Self { target }
  }
}

impl Actor for ForwardToProbe {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    self.target.forward(message, context);
  }
}

// Original: the actor of case 14 that ignores every message.
struct IgnoringActor;

impl Actor for IgnoringActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

// Original: `EventStreamSpec.A`, `B2`, `B3`, `C`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct A;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct B2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct B3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct C;

// Original: `EventStreamSpec.T`, `AT`, `ATT`, `BT`, `BTT`, `CC`, `CCATBT`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct T;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct At;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Att;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Bt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Btt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Cc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CcAtBt;

// Original: the class and trait hierarchy that `classOf` answers in Pekko.
// `CcAtBt` extends `CC`, `ATT`, and `BTT`; the declarations repeat the original
// parents instead of only the direct ones, as Scala writes them.
fn declare_event_stream_hierarchy(stream: &EventStream) {
  stream.declare_subclass::<B2, A>();
  stream.declare_subclass::<B3, A>();
  stream.declare_subclass::<C, B2>();
  stream.declare_subclass::<At, T>();
  stream.declare_subclass::<Att, At>();
  stream.declare_subclass::<Bt, T>();
  stream.declare_subclass::<Btt, Bt>();
  stream.declare_subclass::<CcAtBt, Cc>();
  stream.declare_subclass::<CcAtBt, Att>();
  stream.declare_subclass::<CcAtBt, Btt>();
}

// Original: `expectMsg(event)`.
fn expect_event<E: Any + Clone + PartialEq + core::fmt::Debug>(spec: &mut FraktorSpec, expected: &E) {
  let received: E = spec.expect_msg_type();
  assert_eq!(&received, expected);
}

// Original: `fishForDebugMessage(a, messagePrefix)`.
fn fish_for_debug_message(probe: &mut TestProbe, message_prefix: &str) {
  let found = probe.fish_for_message(default_timeout(), |message| match message.downcast_ref::<Debug>() {
    | Some(debug) => debug.message().starts_with(message_prefix),
    | None => false,
  });
  assert_eq!(found.downcast_ref::<Debug>().unwrap().log_class(), 0, "{message_prefix}");
}

// Original: `verifyLevel(bus, level)`.
//
// The original builds one `Seq[LogEvent]`; a Rust `publish` names the concrete
// type, so the port publishes each event on its own and then takes the events
// whose level the logger accepted, in the same order the original publishes.
fn verify_level(bus: &EventStream, spec: &mut FraktorSpec, level: LogLevel) {
  let debug = Debug::new(String::new(), 0, "debug");
  let info = Info::new(String::new(), 0, "info");
  let warning = Warning::new(String::new(), 0, "warning");
  let error = Error::new(String::new(), 0, "error");
  bus.publish(debug);
  bus.publish(info);
  bus.publish(warning);
  bus.publish(error);
  if LogLevel::Debug <= level {
    let event: Debug = spec.expect_msg_type();
    assert_eq!(event.message(), "debug");
  }
  if LogLevel::Info <= level {
    let event: Info = spec.expect_msg_type();
    assert_eq!(event.message(), "info");
  }
  if LogLevel::Warning <= level {
    let event: Warning = spec.expect_msg_type();
    assert_eq!(event.message(), "warning");
  }
  if LogLevel::Error <= level {
    let event: Error = spec.expect_msg_type();
    assert_eq!(event.message(), "error");
  }
}

// Original: `"remove one unrelated subscription or all subscriptions for the same actor" in { ... }`
//
// The original builds `new EventStream(system, false)`, a stream without debug
// output whose unsubscriber is not started; the port builds the same stream and
// does not start one either. The two channels are `M` and `String`, which are
// unrelated, so removing the `M` subscription leaves the `String` one in place.
#[test]
fn an_event_stream_must_remove_one_unrelated_subscription_or_all_subscriptions_for_the_same_actor() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  let mut listener = TestProbe::new(spec.system_mut());
  assert!(bus.subscribe(Some(listener.ref_handle()), EventClass::of::<M>()).expect("the probe is not null"));
  assert!(bus.subscribe(Some(listener.ref_handle()), EventClass::of::<String>()).expect("the probe is not null"));
  bus.publish(M(1));
  bus.publish(String::from("both subscriptions"));
  let received: M = listener.expect_msg_type();
  assert_eq!(received, M(1));
  let received: String = listener.expect_msg_type();
  assert_eq!(received, "both subscriptions");

  assert!(bus.unsubscribe(Some(listener.ref_handle()), EventClass::of::<M>()).expect("the probe is not null"));
  bus.publish(M(2));
  bus.publish(String::from("remaining subscription"));
  let received: String = listener.expect_msg_type();
  assert_eq!(received, "remaining subscription");
  listener.expect_no_message(Duration::from_millis(100));

  bus.unsubscribe_all(Some(listener.ref_handle())).expect("the probe is not null");
  bus.publish(M(3));
  bus.publish(String::from("no subscriptions"));
  listener.expect_no_message(Duration::from_millis(100));
  spec.terminate();
}

// Original: `"manage subscriptions" in { ... }`
#[test]
fn an_event_stream_must_manage_subscriptions() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), true);
  bus.start_unsubscriber();
  let subscriber = spec.test_actor();

  bus.subscribe(Some(subscriber.clone()), EventClass::of::<M>()).expect("the test actor is not null");
  bus.publish(M(42));
  spec.within(default_timeout(), |spec| {
    expect_event(spec, &M(42));
    bus.unsubscribe_all(Some(subscriber.clone())).expect("the test actor is not null");
    bus.publish(M(13));
    spec.test_kit_mut().expect_no_message(default_timeout());
  });
  spec.terminate();
}

// Original: `"not allow null as subscriber" in { ... }`
#[test]
fn an_event_stream_must_not_allow_null_as_subscriber() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), true);

  let error = bus.subscribe(None, EventClass::of::<M>()).expect_err("a null subscriber is refused");
  assert_eq!(error.to_string(), "subscriber is null");
  spec.terminate();
}

// Original: `"not allow null as unsubscriber" in { ... }`
#[test]
fn an_event_stream_must_not_allow_null_as_unsubscriber() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), true);

  let error = bus.unsubscribe(None, EventClass::of::<M>()).expect_err("a null subscriber is refused");
  assert_eq!(error.to_string(), "subscriber is null");
  let error = bus.unsubscribe_all(None).expect_err("a null subscriber is refused");
  assert_eq!(error.to_string(), "subscriber is null");
  spec.terminate();
}

// Original: `"be able to log unhandled messages" in { ... }`
//
// The original publishes into the stream of a second system and compares the
// published message and the Debug event with `expectMsgAllOf`. The port takes
// both messages under one deadline and looks each one up by type, which is the
// same "one of each, nothing else" contract without depending on the order the
// stream delivers them in.
#[test]
fn an_event_stream_must_be_able_to_log_unhandled_messages() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let mut other = FraktorSpec::new("EventStreamSpecUnhandled");
  other.system_mut().start_dead_letter_listener(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
  let stream = other.system().event_stream();
  stream.start_unhandled_message_forwarder();
  let dead_letters = other.system().dead_letters();
  let subscriber = spec.test_actor();
  stream.subscribe(Some(subscriber.clone()), EventClass::any()).expect("the test actor is not null");

  stream.publish(UnhandledMessage::new(42, dead_letters.clone(), dead_letters.clone()));
  other.system_mut().run_until_idle();
  expect_unhandled_debug(&mut spec, &dead_letters, &dead_letters, -1);

  stream.unsubscribe_all(Some(subscriber)).expect("the test actor is not null");
  spec.terminate();
  other.terminate();
}

fn expect_unhandled_debug(spec: &mut FraktorSpec, sender: &ActorRef, recipient: &ActorRef, expected_class: i32) {
  let messages = spec.test_kit_mut().receive_n(2, default_timeout());
  assert_eq!(messages.len(), 2);
  spec.system_mut().run_until_idle();
  spec.test_kit_mut().expect_no_message(Duration::ZERO);

  let unhandled = messages
    .iter()
    .find_map(|message| message.downcast_ref::<UnhandledMessage>())
    .expect("the unhandled message was not delivered");
  assert_eq!(unhandled.message().downcast_ref::<i32>(), Some(&42));
  assert_eq!(unhandled.sender(), sender);
  assert_eq!(unhandled.recipient(), recipient);

  let debug =
    messages.iter().find_map(|message| message.downcast_ref::<Debug>()).expect("the debug event was not delivered");
  assert_eq!(debug.level(), LogLevel::Debug);
  assert!(debug.mdc().is_empty());
  let expected_path = recipient.path().to_string();
  let expected_text = format!("unhandled message from Actor[{}]: 42", sender.path());
  assert_eq!(
    (debug.log_source(), debug.log_class(), debug.message()),
    (expected_path.as_str(), expected_class, expected_text.as_str()),
    "forwarded Debug (recipient path, recipient class, text naming sender)"
  );
}

fn observe_unhandled(spec: &FraktorSpec) -> EventStream {
  let stream = spec.system().event_stream();
  stream.start_unhandled_message_forwarder();
  for channel in [EventClass::of::<UnhandledMessage>(), EventClass::of::<Debug>()] {
    assert!(stream.subscribe(Some(spec.test_actor()), channel).unwrap());
  }
  stream
}

#[test]
fn unhandled_delivery_reports_the_recipients_path_and_class_and_names_the_sender() {
  let mut spec = FraktorSpec::new("UnhandledDelivery");
  observe_unhandled(&spec);
  let sender = spec.system().dead_letters();
  let recipient = spec.system_mut().actor_of_named(Props::empty(), "receiver").unwrap();
  assert_ne!(sender.path(), recipient.path());
  recipient.tell(42_i32, sender.clone());
  expect_unhandled_debug(&mut spec, &sender, &recipient, -2);
  spec.terminate();
}

#[test]
fn unhandled_delivery_to_a_guardian_keeps_its_class_through_direct_and_selected_delivery() {
  let mut spec = FraktorSpec::new("UnhandledGuardians");
  observe_unhandled(&spec);
  let sender = spec.system().dead_letters();
  let root = sender.path().parent();
  for (path, class) in [(root.with_child("user"), -3), (root.with_child("system"), -3), (root, -4)] {
    let guardian = spec.system().resolve_actor_ref(&path);
    guardian.tell(42_i32, sender.clone());
    expect_unhandled_debug(&mut spec, &sender, &guardian, class);
    spec.system().actor_selection(&path).tell(42_i32, sender.clone());
    expect_unhandled_debug(&mut spec, &sender, &guardian, class);
  }
  spec.terminate();
}

#[test]
fn unhandled_delivery_distinguishes_children_router_heads_and_test_actor_refs() {
  let mut spec = FraktorSpec::new("UnhandledActorRefs");
  observe_unhandled(&spec);
  let sender = spec.system().dead_letters();
  let parent = spec.system_mut().actor_of(Props::new(|| IgnoringActor));
  spec.system_mut().run_until_idle();
  let child = spec
    .system()
    .downgrade()
    .try_spawn_child(&parent, Props::empty(), Some("child"), SupervisorStrategy::default_strategy())
    .unwrap();
  // The current top-level router reports unhandled messages at its head (#269).
  let router =
    Props::empty().with_router(RouterConfig { pool: PoolKind::Broadcast, nr_of_instances: 2, router_dispatcher: None });
  let head = spec.system_mut().actor_of(router);
  let test_ref = TestActorRef::from_props(spec.system_mut(), Props::empty()).actor_ref();
  for (recipient, class) in [(child, -3), (head, -5), (test_ref, -6)] {
    recipient.tell(42_i32, sender.clone());
    expect_unhandled_debug(&mut spec, &sender, &recipient, class);
  }
  spec.terminate();
}

struct MakeDetachedRef;

impl Actor for MakeDetachedRef {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    let stopped = message.downcast_ref::<ActorRef>().unwrap();
    context.sender().tell(context.stopped_noop_ref(stopped), context.self_ref());
  }
}

#[test]
fn synthetic_unhandled_notifications_keep_zero_for_unclassified_refs() {
  let mut spec = FraktorSpec::new("UnhandledSynthetic");
  let stream = observe_unhandled(&spec);
  let sender = spec.system().dead_letters();
  let observer = spec.test_actor();
  let function = spec.system_mut().function_ref("capture-ask", move |reply_to, _| {
    observer.tell(reply_to.clone(), observer.clone());
  });
  let _ask = function.ask("capture");
  let reply_to: ActorRef = spec.expect_msg_type();
  let missing = spec.system().resolve_actor_ref(&sender.path().parent().with_child("missing"));
  let old = spec.system_mut().actor_of(Props::empty());
  spec.system_mut().stop(&old);
  spec.system_mut().run_until_idle();
  let maker = spec.system_mut().actor_of(Props::new(|| MakeDetachedRef));
  maker.tell(old.clone(), spec.test_actor());
  let detached: ActorRef = spec.expect_msg_type();
  assert_eq!(old, detached);
  assert_eq!(old.path(), detached.path());
  for recipient in [function, reply_to, missing, detached] {
    stream.publish(UnhandledMessage::new(42_i32, sender.clone(), recipient.clone()));
    expect_unhandled_debug(&mut spec, &sender, &recipient, 0);
  }
  stream.publish(UnhandledMessage::new(42_i32, sender.clone(), old.clone()));
  expect_unhandled_debug(&mut spec, &sender, &old, -2);
  spec.terminate();
}

#[test]
fn subscription_debug_keeps_class_zero_and_explicit_debug_keeps_the_publishers_class() {
  let mut spec = FraktorSpec::new("SubscriptionDebugClass");
  let stream = EventStream::new(spec.system().downgrade(), true);
  assert!(stream.subscribe(Some(spec.test_actor()), EventClass::of::<Debug>()).unwrap());
  let target = spec.system_mut().actor_of(Props::new(|| IgnoringActor));
  let channel = EventClass::of::<M>();
  assert!(stream.subscribe(Some(target.clone()), channel).unwrap());
  assert!(stream.unsubscribe(Some(target.clone()), channel).unwrap());
  stream.unsubscribe_all(Some(target.clone())).unwrap();
  for text in [
    format!("subscribing {} to channel {channel}", target.path()),
    format!("unsubscribing {} from channel {channel}", target.path()),
    format!("unsubscribing {} from all channels", target.path()),
  ] {
    let debug: Debug = spec.expect_msg_type();
    assert_eq!((debug.log_source(), debug.log_class(), debug.message()), ("EventStream", 0, text.as_str()));
  }
  for class in [i32::MIN, -1, 0, 3, i32::MAX] {
    LogPublisher::new(&stream, "manual", LogClass::new(class)).log::<i32>(LogLevel::Debug, "manual", &[]);
    let debug: Debug = spec.expect_msg_type();
    assert_eq!(debug.log_class(), class);
  }
  spec.terminate();
}

// Original: `"manage log levels" in { ... }`
#[test]
fn an_event_stream_must_manage_log_levels() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  let logger = spec.system_mut().actor_of(Props::new(MyLog::new));
  bus.start_default_loggers(&[logger], LogLevel::Info);

  bus.publish(SetTarget { target: spec.test_actor() });
  spec.expect_msg("OK");
  spec.within(default_timeout(), |spec| {
    verify_level(&bus, spec, LogLevel::Info);
    bus.set_log_level(LogLevel::Warning);
    verify_level(&bus, spec, LogLevel::Warning);
    bus.set_log_level(LogLevel::Debug);
    verify_level(&bus, spec, LogLevel::Debug);
    bus.set_log_level(LogLevel::Error);
    verify_level(&bus, spec, LogLevel::Error);
  });
  spec.terminate();
}

// Original: `"manage sub-channels using classes" in { ... }`
#[test]
fn an_event_stream_must_manage_sub_channels_using_classes() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  declare_event_stream_hierarchy(&bus);
  let a = A;
  let b2 = B2;
  let b3 = B3;
  let c = C;
  let subscriber = spec.test_actor();

  spec.within(default_timeout(), |spec| {
    assert!(bus.subscribe(Some(subscriber.clone()), EventClass::of::<B3>()).expect("the test actor is not null"));
    bus.publish(c);
    bus.publish(b3);
    expect_event(spec, &b3);

    assert!(bus.subscribe(Some(subscriber.clone()), EventClass::of::<A>()).expect("the test actor is not null"));
    bus.publish(c);
    expect_event(spec, &c);
    bus.publish(b2);
    expect_event(spec, &b2);

    // Pekko's `unsubscribe(B2)` removes the value from the B2 key although B2
    // was only reached through the subscription to A, and answers `true`.
    assert!(bus.unsubscribe(Some(subscriber.clone()), EventClass::of::<B2>()).expect("the test actor is not null"));
    bus.publish(c);
    bus.publish(b3);
    bus.publish(a);
    expect_event(spec, &b3);
    expect_event(spec, &a);
    spec.test_kit_mut().expect_no_message(default_timeout());
  });
  spec.terminate();
}

// Original: `"... (update on subscribe)" in { ... }`
#[test]
fn an_event_stream_must_manage_sub_channels_using_classes_and_traits_update_on_subscribe() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  declare_event_stream_hierarchy(&bus);
  let tm1 = Cc;
  let tm2 = CcAtBt;
  let mut a1 = TestProbe::new(spec.system_mut());
  let mut a2 = TestProbe::new(spec.system_mut());
  let mut a3 = TestProbe::new(spec.system_mut());
  let mut a4 = TestProbe::new(spec.system_mut());

  assert!(bus.subscribe(Some(a1.ref_handle()), EventClass::of::<At>()).expect("the probe is not null"));
  assert!(bus.subscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()).expect("the probe is not null"));
  assert!(bus.subscribe(Some(a3.ref_handle()), EventClass::of::<Cc>()).expect("the probe is not null"));
  assert!(bus.subscribe(Some(a4.ref_handle()), EventClass::of::<CcAtBt>()).expect("the probe is not null"));
  bus.publish(tm1);
  bus.publish(tm2);
  // The original casts the received value to the subscribed trait; the port
  // asserts the concrete event, which is the value that cast yields.
  let received: CcAtBt = a1.expect_msg_type();
  assert_eq!(received, tm2);
  let received: CcAtBt = a2.expect_msg_type();
  assert_eq!(received, tm2);
  let received: Cc = a3.expect_msg_type();
  assert_eq!(received, tm1);
  // The second event is a CCATBT, which reaches a3 through its CC
  // subscription; the port keeps the concrete type the message carries.
  let received: CcAtBt = a3.expect_msg_type();
  assert_eq!(received, tm2);
  let received: CcAtBt = a4.expect_msg_type();
  assert_eq!(received, tm2);

  assert!(bus.unsubscribe(Some(a1.ref_handle()), EventClass::of::<At>()).expect("the probe is not null"));
  assert!(bus.unsubscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()).expect("the probe is not null"));
  assert!(bus.unsubscribe(Some(a3.ref_handle()), EventClass::of::<Cc>()).expect("the probe is not null"));
  assert!(bus.unsubscribe(Some(a4.ref_handle()), EventClass::of::<CcAtBt>()).expect("the probe is not null"));
  spec.terminate();
}

// Original: `"... (update on unsubscribe)" in { ... }`
#[test]
fn an_event_stream_must_manage_sub_channels_using_classes_and_traits_update_on_unsubscribe() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  declare_event_stream_hierarchy(&bus);
  let tm1 = Cc;
  let tm2 = CcAtBt;
  let mut a1 = TestProbe::new(spec.system_mut());
  let mut a2 = TestProbe::new(spec.system_mut());
  let mut a3 = TestProbe::new(spec.system_mut());
  let mut a4 = TestProbe::new(spec.system_mut());

  assert!(bus.subscribe(Some(a1.ref_handle()), EventClass::of::<At>()).expect("the probe is not null"));
  assert!(bus.subscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()).expect("the probe is not null"));
  assert!(bus.subscribe(Some(a3.ref_handle()), EventClass::of::<Cc>()).expect("the probe is not null"));
  assert!(bus.subscribe(Some(a4.ref_handle()), EventClass::of::<CcAtBt>()).expect("the probe is not null"));
  assert!(bus.unsubscribe(Some(a3.ref_handle()), EventClass::of::<Cc>()).expect("the probe is not null"));
  bus.publish(tm1);
  bus.publish(tm2);
  let received: CcAtBt = a1.expect_msg_type();
  assert_eq!(received, tm2);
  let received: CcAtBt = a2.expect_msg_type();
  assert_eq!(received, tm2);
  a3.expect_no_message(one_second());
  let received: CcAtBt = a4.expect_msg_type();
  assert_eq!(received, tm2);

  assert!(bus.unsubscribe(Some(a1.ref_handle()), EventClass::of::<At>()).expect("the probe is not null"));
  assert!(bus.unsubscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()).expect("the probe is not null"));
  assert!(bus.unsubscribe(Some(a4.ref_handle()), EventClass::of::<CcAtBt>()).expect("the probe is not null"));
  spec.terminate();
}

// Original: `"... (update on unsubscribe all)" in { ... }`
#[test]
fn an_event_stream_must_manage_sub_channels_using_classes_and_traits_update_on_unsubscribe_all() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  declare_event_stream_hierarchy(&bus);
  let tm1 = Cc;
  let tm2 = CcAtBt;
  let mut a1 = TestProbe::new(spec.system_mut());
  let mut a2 = TestProbe::new(spec.system_mut());
  let mut a3 = TestProbe::new(spec.system_mut());
  let mut a4 = TestProbe::new(spec.system_mut());

  assert!(bus.subscribe(Some(a1.ref_handle()), EventClass::of::<At>()).expect("the probe is not null"));
  assert!(bus.subscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()).expect("the probe is not null"));
  assert!(bus.subscribe(Some(a3.ref_handle()), EventClass::of::<Cc>()).expect("the probe is not null"));
  assert!(bus.subscribe(Some(a4.ref_handle()), EventClass::of::<CcAtBt>()).expect("the probe is not null"));
  bus.unsubscribe_all(Some(a3.ref_handle())).expect("the probe is not null");
  bus.publish(tm1);
  bus.publish(tm2);
  let received: CcAtBt = a1.expect_msg_type();
  assert_eq!(received, tm2);
  let received: CcAtBt = a2.expect_msg_type();
  assert_eq!(received, tm2);
  a3.expect_no_message(one_second());
  let received: CcAtBt = a4.expect_msg_type();
  assert_eq!(received, tm2);

  assert!(bus.unsubscribe(Some(a1.ref_handle()), EventClass::of::<At>()).expect("the probe is not null"));
  assert!(bus.unsubscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()).expect("the probe is not null"));
  assert!(bus.unsubscribe(Some(a4.ref_handle()), EventClass::of::<CcAtBt>()).expect("the probe is not null"));
  spec.terminate();
}

// Original: `"... (update on publish)" in { ... }`
#[test]
fn an_event_stream_must_manage_sub_channels_using_classes_and_traits_update_on_publish() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  declare_event_stream_hierarchy(&bus);
  let tm1 = Cc;
  let tm2 = CcAtBt;
  let mut a1 = TestProbe::new(spec.system_mut());
  let mut a2 = TestProbe::new(spec.system_mut());

  assert!(bus.subscribe(Some(a1.ref_handle()), EventClass::of::<At>()).expect("the probe is not null"));
  assert!(bus.subscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()).expect("the probe is not null"));
  bus.publish(tm1);
  bus.publish(tm2);
  let received: CcAtBt = a1.expect_msg_type();
  assert_eq!(received, tm2);
  let received: CcAtBt = a2.expect_msg_type();
  assert_eq!(received, tm2);

  assert!(bus.unsubscribe(Some(a1.ref_handle()), EventClass::of::<At>()).expect("the probe is not null"));
  assert!(bus.unsubscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()).expect("the probe is not null"));
  spec.terminate();
}

// Original: `"... (unsubscribe classes used with trait)" in { ... }`
#[test]
fn an_event_stream_must_manage_sub_channels_using_classes_and_traits_unsubscribe_classes_used_with_trait() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  declare_event_stream_hierarchy(&bus);
  let tm1 = Cc;
  let tm2 = CcAtBt;
  let mut a1 = TestProbe::new(spec.system_mut());
  let mut a2 = TestProbe::new(spec.system_mut());
  let mut a3 = TestProbe::new(spec.system_mut());

  assert!(bus.subscribe(Some(a1.ref_handle()), EventClass::of::<At>()).expect("the probe is not null"));
  assert!(bus.subscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()).expect("the probe is not null"));
  assert!(bus.subscribe(Some(a2.ref_handle()), EventClass::of::<Cc>()).expect("the probe is not null"));
  assert!(bus.subscribe(Some(a3.ref_handle()), EventClass::of::<Cc>()).expect("the probe is not null"));
  assert!(bus.unsubscribe(Some(a2.ref_handle()), EventClass::of::<Cc>()).expect("the probe is not null"));
  // The probe subscribed to CC, so unsubscribing it from CCATBT removes the
  // subscription CC gave it to that sub-channel, and answers `true`.
  assert!(bus.unsubscribe(Some(a3.ref_handle()), EventClass::of::<CcAtBt>()).expect("the probe is not null"));
  bus.publish(tm1);
  bus.publish(tm2);
  let received: CcAtBt = a1.expect_msg_type();
  assert_eq!(received, tm2);
  let received: CcAtBt = a2.expect_msg_type();
  assert_eq!(received, tm2);
  let received: Cc = a3.expect_msg_type();
  assert_eq!(received, tm1);

  assert!(bus.unsubscribe(Some(a1.ref_handle()), EventClass::of::<At>()).expect("the probe is not null"));
  assert!(bus.unsubscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()).expect("the probe is not null"));
  assert!(bus.unsubscribe(Some(a3.ref_handle()), EventClass::of::<Cc>()).expect("the probe is not null"));
  spec.terminate();
}

// Original: `"... (subscribe after publish)" in { ... }`
#[test]
fn an_event_stream_must_manage_sub_channels_using_classes_and_traits_subscribe_after_publish() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  declare_event_stream_hierarchy(&bus);
  let tm1 = CcAtBt;
  let mut a1 = TestProbe::new(spec.system_mut());
  let mut a2 = TestProbe::new(spec.system_mut());

  assert!(bus.subscribe(Some(a1.ref_handle()), EventClass::of::<At>()).expect("the probe is not null"));
  bus.publish(tm1);
  let received: CcAtBt = a1.expect_msg_type();
  assert_eq!(received, tm1);
  a2.expect_no_message(one_second());
  assert!(bus.subscribe(Some(a2.ref_handle()), EventClass::of::<Btt>()).expect("the probe is not null"));
  bus.publish(tm1);
  let received: CcAtBt = a1.expect_msg_type();
  assert_eq!(received, tm1);
  let received: CcAtBt = a2.expect_msg_type();
  assert_eq!(received, tm1);

  assert!(bus.unsubscribe(Some(a1.ref_handle()), EventClass::of::<At>()).expect("the probe is not null"));
  assert!(bus.unsubscribe(Some(a2.ref_handle()), EventClass::of::<Btt>()).expect("the probe is not null"));
  spec.terminate();
}

// Original: `"unsubscribe an actor on its termination" in { ... }`
#[test]
fn an_event_stream_must_unsubscribe_an_actor_on_its_termination() {
  let mut spec = FraktorSpec::new("EventStreamSpecUnsubscribeOnTerminated");
  let stream = EventStream::new(spec.system().downgrade(), true);
  stream.start_unsubscriber();
  let mut a1 = TestProbe::new(spec.system_mut());
  let mut a2 = TestProbe::new(spec.system_mut());
  let a1_ref = a1.ref_handle();
  let target = spec.system_mut().actor_of(Props::new(move || ForwardToProbe::new(a1_ref.clone())));
  let tm = A;

  assert!(stream.subscribe(Some(a2.ref_handle()), EventClass::any()).expect("the probe is not null"));
  assert!(stream.subscribe(Some(target.clone()), EventClass::of::<A>()).expect("the actor is not null"));
  assert!(!stream.subscribe(Some(target.clone()), EventClass::of::<A>()).expect("the actor is not null"));

  let sender = ImplicitSender::self_actor_ref(&spec);
  target.tell("PoisonPill", sender);
  fish_for_debug_message(&mut a2, &format!("unsubscribing {} from all channels", target.path()));
  fish_for_debug_message(&mut a2, &format!("unwatching {}", target.path()));

  stream.publish(tm);
  a1.expect_no_message(one_second());
  let received: A = a2.expect_msg_type();
  assert_eq!(received, tm);
  spec.terminate();
}

// Original: `"unsubscribe the actor, when it subscribes already in terminated state" in { ... }`
#[test]
fn an_event_stream_must_unsubscribe_the_actor_when_it_subscribes_already_in_terminated_state() {
  let mut spec = FraktorSpec::new("EventStreamSpecUnsubscribeTerminated");
  let stream = EventStream::new(spec.system().downgrade(), true);
  stream.start_unsubscriber();
  let mut probe = TestProbe::new(spec.system_mut());

  let terminated = spec.system_mut().actor_of(Props::new(|| IgnoringActor));
  spec.test_kit_mut().watch(&terminated);
  let sender = ImplicitSender::self_actor_ref(&spec);
  terminated.tell("PoisonPill", sender);
  spec.test_kit_mut().expect_msg_terminated(default_timeout());

  assert!(stream.subscribe(Some(probe.ref_handle()), EventClass::any()).expect("the probe is not null"));
  // The actor is terminated; the subscription is removed again right away.
  assert!(stream.subscribe(Some(terminated.clone()), EventClass::of::<A>()).expect("the actor is not null"));
  fish_for_debug_message(&mut probe, &format!("unsubscribing {} from all channels", terminated.path()));

  // Once unsubscribed, the same terminated actor can subscribe again.
  let resubscribed = spec.await_assert(default_timeout(), poll_interval(), || {
    stream.subscribe(Some(terminated.clone()), EventClass::of::<A>()).expect("the actor is not null")
  });
  assert!(resubscribed);
  fish_for_debug_message(&mut probe, &format!("unsubscribing {} from all channels", terminated.path()));
  spec.terminate();
}

// Original: `"not allow initializing a TerminatedUnsubscriber twice" in { ... }`
#[test]
fn an_event_stream_must_not_allow_initializing_a_terminated_unsubscriber_twice() {
  let mut spec = FraktorSpec::new("MustNotAllowDoubleInitOfTerminatedUnsubscriber");
  let stream = spec.system().event_stream();
  let probe = TestProbe::new(spec.system_mut());

  let used_as_unsubscriber = stream.init_unsubscriber(probe.ref_handle());
  assert!(!used_as_unsubscriber);
  spec.terminate();
}

// Original: `"unwatch an actor from unsubscriber when that actor unsubscribes from the stream" in { ... }`
#[test]
fn an_event_stream_must_unwatch_an_actor_from_unsubscriber_when_that_actor_unsubscribes_from_the_stream() {
  let mut spec = FraktorSpec::new("MustUnregisterDuringUnsubscribe");
  let stream = EventStream::new(spec.system().downgrade(), true);
  stream.start_unsubscriber();
  let mut a1 = TestProbe::new(spec.system_mut());
  let a2 = TestProbe::new(spec.system_mut());
  let a2_ref = a2.ref_handle();

  assert!(stream.subscribe(Some(a1.ref_handle()), EventClass::of::<Debug>()).expect("the probe is not null"));
  assert!(stream.subscribe(Some(a2_ref.clone()), EventClass::of::<A>()).expect("the probe is not null"));
  fish_for_debug_message(&mut a1, &format!("watching {}", a2_ref.path()));

  stream.unsubscribe_all(Some(a2_ref.clone())).expect("the probe is not null");
  fish_for_debug_message(&mut a1, &format!("unwatching {}", a2_ref.path()));
  spec.terminate();
}

// Original: `"unwatch an actor from unsubscriber when that actor unsubscribes from channels it subscribed" in { ... }`
#[test]
fn an_event_stream_must_unwatch_an_actor_from_unsubscriber_when_that_actor_unsubscribes_from_channels_it_subscribed() {
  let mut spec = FraktorSpec::new("MustUnregisterWhenNoMoreChannelSubscriptions");
  let stream = EventStream::new(spec.system().downgrade(), true);
  stream.start_unsubscriber();
  declare_event_stream_hierarchy(&stream);
  let mut a1 = TestProbe::new(spec.system_mut());
  let a2 = TestProbe::new(spec.system_mut());
  let a2_ref = a2.ref_handle();

  assert!(stream.subscribe(Some(a1.ref_handle()), EventClass::of::<Debug>()).expect("the probe is not null"));
  assert!(stream.subscribe(Some(a2_ref.clone()), EventClass::of::<A>()).expect("the probe is not null"));
  assert!(stream.subscribe(Some(a2_ref.clone()), EventClass::of::<T>()).expect("the probe is not null"));
  // The unsubscriber starts to watch each time; watching is idempotent.
  fish_for_debug_message(&mut a1, &format!("watching {}", a2_ref.path()));
  fish_for_debug_message(&mut a1, &format!("watching {}", a2_ref.path()));

  assert!(stream.unsubscribe(Some(a2_ref.clone()), EventClass::of::<A>()).expect("the probe is not null"));
  fish_for_debug_message(&mut a1, &format!("unsubscribing {} from channel {}", a2_ref.path(), EventClass::of::<A>()));
  a1.expect_no_message(one_second());

  assert!(stream.unsubscribe(Some(a2_ref.clone()), EventClass::of::<T>()).expect("the probe is not null"));
  // The two entries are produced on different paths, so their order is not
  // fixed; both must arrive.
  let first: Debug = a1.expect_msg_type();
  let second: Debug = a1.expect_msg_type();
  assert_eq!((first.log_class(), second.log_class()), (0, 0));
  let entries = [first.message().to_string(), second.message().to_string()];
  let channel_t = format!("unsubscribing {} from channel {}", a2_ref.path(), EventClass::of::<T>());
  let unwatching = format!("unwatching {}, since has no subscriptions", a2_ref.path());
  assert!(entries.iter().any(|entry| entry.starts_with(&channel_t)));
  assert!(entries.iter().any(|entry| entry.starts_with(&unwatching)));
  a1.expect_no_message(one_second());

  assert!(!stream.unsubscribe(Some(a2_ref.clone()), EventClass::of::<T>()).expect("the probe is not null"));
  spec.terminate();
}
