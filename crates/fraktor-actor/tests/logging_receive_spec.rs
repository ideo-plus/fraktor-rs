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
// actor-tests/src/test/scala/org/apache/pekko/event/LoggingReceiveSpec.scala

use std::any::type_name;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::logging::{
  ActorLogClass, Debug, Error, Info, LogEvent, LogLevel, LogPublisher, LoggingReceive, Mdc, MdcValue,
};
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, DebugSettings, DiagnosticActorLogging, Kill, PoisonPill, Props, Receive, UnhandledMessage,
};
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::supervision::{Directive, RestartLimit, RestartWindow, SupervisorStrategy};
use fraktor_testkit::event_filter::{EventFilter, EventSinkRegistry};
use fraktor_testkit::test_actor_ref::{TestActorRef, CALLING_THREAD_DISPATCHER_ID};
use fraktor_testkit::test_kit::TestProbe;

const TIMEOUT: Duration = Duration::from_secs(3);

struct TestLogActor;

impl Actor for TestLogActor {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {}

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(5), RestartWindow::Within(Duration::from_secs(5)))
      .with_decider(|_, _| Directive::Restart)
  }
}

fn lifecycle_system() -> ActorSystem {
  debug_system("lifecycle", DebugSettings::defaults().with_lifecycle(true))
}

fn debug_system(name: &str, settings: DebugSettings) -> ActorSystem {
  let dispatchers = Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_owned(),
    kind: DispatcherKind::CallingThread,
  }]);
  let setup = ActorSystemSetup::empty().and(settings).and(dispatchers);
  let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  system.event_stream().set_log_level(LogLevel::Debug);
  system
}

#[test]
fn an_actor_must_log_death_watch_events_if_requested() {
  let mut system = lifecycle_system();
  let mut probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()).unwrap());
  let supervisor = TestActorRef::new(&mut system, || TestLogActor);
  let child = TestActorRef::with_supervisor_and_name(&mut system, || TestLogActor, &supervisor.actor_ref(), "none")
    .unwrap()
    .actor_ref();
  let path = child.path().to_string();

  supervisor.watch(&child);
  let watched = probe.fish_for_specific_message(TIMEOUT, |message| {
    message
      .downcast_ref::<Debug>()
      .filter(|event| event.log_source() == path && event.message().starts_with("now watched by"))
      .cloned()
  });
  assert_eq!(watched.actor_log_class(), Some(ActorLogClass::of::<TestLogActor>()));

  supervisor.unwatch(&child);
  let unwatched = probe.fish_for_specific_message(TIMEOUT, |message| {
    message
      .downcast_ref::<Debug>()
      .filter(|event| event.log_source() == path && event.message().starts_with("no longer watched by"))
      .cloned()
  });
  assert_eq!(unwatched.actor_log_class(), Some(ActorLogClass::of::<TestLogActor>()));
}

#[test]
fn an_actor_must_log_supervision_events_if_requested() {
  let mut system = lifecycle_system();
  let mut probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()).unwrap());
  let deadline = Instant::now() + TIMEOUT;
  let supervisor = TestActorRef::new(&mut system, || TestLogActor);
  expect_supervising(&mut probe, deadline, &supervisor.supervisor().path().to_string());

  TestActorRef::with_supervisor_and_name(&mut system, || TestLogActor, &supervisor.actor_ref(), "none").unwrap();
  expect_supervising(&mut probe, deadline, &supervisor.actor_ref().path().to_string());
}

fn expect_supervising(probe: &mut TestProbe, deadline: Instant, source: &str) {
  probe.fish_for_message(deadline.saturating_duration_since(Instant::now()), |message| {
    message
      .downcast_ref::<Debug>()
      .is_some_and(|event| event.log_source() == source && event.message().starts_with("now supervising"))
  });
}

fn expect_each<const N: usize>(probe: &mut TestProbe, deadline: Instant, identify: impl Fn(&Message) -> Option<usize>) {
  let mut seen = [false; N];
  while seen.contains(&false) {
    let next = probe.fish_for_specific_message(deadline.saturating_duration_since(Instant::now()), |message| {
      identify(message).filter(|&index| !seen[index])
    });
    seen[next] = true;
  }
}

#[test]
fn an_actor_must_log_life_cycle_events_if_requested() {
  let mut system = lifecycle_system();
  system.set_event_sink(Arc::new(EventSinkRegistry::new()));
  let mut probe = TestProbe::new(&mut system);
  let stream = system.event_stream();
  assert!(stream.subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()).unwrap());
  assert!(stream.subscribe(Some(probe.ref_handle()), EventClass::of::<Error>()).unwrap());
  let deadline = Instant::now() + TIMEOUT;
  let supervisor = TestActorRef::new(&mut system, || TestLogActor).actor_ref();
  let parent = supervisor.path().to_string();
  let actor_class = Some(ActorLogClass::of::<TestLogActor>());
  expect_each::<2>(&mut probe, deadline, |message| {
    let event = message.downcast_ref::<Debug>()?;
    if event.message().starts_with("now supervising") {
      return Some(1);
    }
    (event.log_source() == parent && event.actor_log_class() == actor_class && event.message().starts_with("started"))
      .then_some(0)
  });

  let child =
    TestActorRef::with_supervisor_and_name(&mut system, || TestLogActor, &supervisor, "none").unwrap().actor_ref();
  let child_path = child.path().to_string();
  let started = format!("started ({}", type_name::<TestLogActor>());
  let supervising = format!("now supervising {child}");
  expect_each::<2>(&mut probe, deadline, |message| {
    let event = message.downcast_ref::<Debug>().filter(|event| event.actor_log_class() == actor_class)?;
    if event.log_source() == parent && event.message() == supervising {
      return Some(1);
    }
    (event.log_source() == child_path && event.message().starts_with(&started)).then_some(0)
  });

  let sender = system.dead_letters();
  EventFilter::typed("ActorKilledException").with_occurrences(1).intercept(&mut system, || child.tell(Kill, sender));
  expect_each::<3>(&mut probe, deadline, |message| {
    if let Some(event) = message.downcast_ref::<Error>() {
      return (event.log_source() == child_path
        && event.cause_name() == Some("ActorKilledException")
        && event.message() == "Kill")
        .then_some(0);
    }
    let event = message.downcast_ref::<Debug>()?;
    if event.log_source() != child_path || event.actor_log_class() != actor_class {
      return None;
    }
    match event.message() {
      | "restarting" => Some(1),
      | "restarted" => Some(2),
      | _ => None,
    }
  });

  system.stop(&supervisor);
  expect_each::<3>(&mut probe, deadline, |message| {
    let event = message.downcast_ref::<Debug>().filter(|event| event.actor_log_class() == actor_class)?;
    match (event.log_source(), event.message()) {
      | (source, "stopped") if source == child_path => Some(0),
      | (source, "stopping") if source == parent => Some(1),
      | (source, "stopped") if source == parent => Some(2),
      | _ => None,
    }
  });
}

fn receive_logging_system() -> ActorSystem {
  debug_system("logging", DebugSettings::defaults().with_receive(true))
}

fn debug_probe(system: &mut ActorSystem) -> TestProbe {
  let probe = TestProbe::new(system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()).unwrap());
  probe
}

struct LoggedActor(Box<dyn Receive>);

impl Actor for LoggedActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    self.0.receive(context, message);
  }
}

struct ReceiveUnit;

impl Receive for ReceiveUnit {
  fn is_defined_at(&self, _: &ActorContext<'_>, message: &Message) -> bool {
    message.is::<()>()
  }

  fn apply(&mut self, _: &mut ActorContext<'_>, _: Message) {}
}

struct Reply;

impl Receive for Reply {
  fn is_defined_at(&self, _: &ActorContext<'_>, _: &Message) -> bool {
    true
  }

  fn apply(&mut self, context: &mut ActorContext<'_>, _: Message) {
    context.tell(&context.sender(), "x");
  }
}

#[test]
fn logging_receive_must_decorate_a_receive() {
  let mut system = receive_logging_system();
  let mut probe = debug_probe(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<UnhandledMessage>()).unwrap());
  let actor = system.actor_of(Props::new(|| {
    LoggedActor(Box::new(LoggingReceive::new(Some("funky".to_owned()), Box::new(ReceiveUnit))))
  }));
  let sender = system.dead_letters();
  let expected = format!("received unhandled message hallo from {sender}");
  actor.tell("hallo", sender);
  let event = probe.expect_msg_type::<Debug>();
  assert_eq!(
    (event.log_source(), event.log_class(), event.actor_log_class(), event.message()),
    ("funky", 0, None, expected.as_str())
  );
  probe.expect_msg_type::<UnhandledMessage>();
}

struct SwitchingActor(Box<dyn Receive>);

impl Actor for SwitchingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<&str>() == Some(&"becomenull") {
      let mut switched = ReceiveUnit;
      context.push_behavior(move |context, message| switched.receive(context, message));
    } else {
      self.0.receive(context, message);
    }
  }
}

fn expect_handled_reply(probe: &mut TestProbe, actor: &TestActorRef, class: ActorLogClass) {
  let event = probe.expect_msg_type::<Debug>();
  let expected = format!("received handled message buh from {}", probe.ref_handle());
  assert_eq!(event.log_source(), actor.actor_ref().path().to_string());
  assert_eq!(event.actor_log_class(), Some(class));
  assert_eq!(event.message(), expected);
  probe.expect_msg(&"x");
}

#[test]
fn logging_receive_must_be_added_on_actor_if_requested() {
  let mut system = receive_logging_system();
  let mut probe = debug_probe(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<UnhandledMessage>()).unwrap());
  let actor = TestActorRef::from_props(
    &mut system,
    Props::with_context(|context| SwitchingActor(LoggingReceive::apply(context, Box::new(Reply)))),
  );
  actor.tell("buh", probe.ref_handle());
  expect_handled_reply(&mut probe, &actor, ActorLogClass::of::<SwitchingActor>());

  actor.tell("becomenull", probe.ref_handle());
  actor.tell("bah", probe.ref_handle());
  let unhandled = probe.expect_msg_type::<UnhandledMessage>();
  assert_eq!(unhandled.message().downcast_ref::<&str>(), Some(&"bah"));
  assert_eq!(unhandled.recipient(), &actor.actor_ref());
}

#[test]
fn logging_receive_must_not_duplicate_logging() {
  let mut system = receive_logging_system();
  let mut probe = debug_probe(&mut system);
  let actor = TestActorRef::from_props(
    &mut system,
    Props::with_context(|context| {
      let logged = LoggingReceive::apply(context, Box::new(Reply));
      LoggedActor(LoggingReceive::apply(context, logged))
    }),
  );
  actor.tell("buh", probe.ref_handle());
  expect_handled_reply(&mut probe, &actor, ActorLogClass::of::<LoggedActor>());
}

struct Hello;

impl Receive for Hello {
  fn is_defined_at(&self, _: &ActorContext<'_>, message: &Message) -> bool {
    message.downcast_ref::<&str>() == Some(&"hello")
  }

  fn apply(&mut self, _: &mut ActorContext<'_>, _: Message) {}
}

struct DiagnosticReceive {
  log: LogPublisher,
  receive: Option<Box<dyn Receive>>,
}

impl Actor for DiagnosticReceive {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    self.receive = Some(LoggingReceive::apply(context, Box::new(Hello)));
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    self.receive.as_mut().unwrap().receive(context, message);
  }
}

impl DiagnosticActorLogging for DiagnosticReceive {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }

  fn mdc(&mut self, _: &Message) -> Mdc {
    Mdc::from([("hello".to_owned(), MdcValue::from("mdc"))])
  }
}

#[test]
fn logging_receive_must_log_with_mdc() {
  let mut system = receive_logging_system();
  let mut probe = debug_probe(&mut system);
  let actor = system.actor_of(Props::diagnostic(|log| DiagnosticReceive { log, receive: None }));
  actor.tell("hello", system.dead_letters());
  let expected = Mdc::from([("hello".to_owned(), MdcValue::from("mdc"))]);
  probe
    .fish_for_message(TIMEOUT, |message| message.downcast_ref::<Debug>().is_some_and(|event| event.mdc() == &expected));
}

#[test]
fn logging_receive_must_support_various_log_level() {
  let mut system = receive_logging_system();
  let mut probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Info>()).unwrap());
  let actor = TestActorRef::from_props(
    &mut system,
    Props::with_context(|context| {
      LoggedActor(LoggingReceive::apply_with_level(context, LogLevel::Info, Box::new(Reply)))
    }),
  );
  actor.tell("buh", probe.ref_handle());
  let expected = format!("received handled message buh from {}", probe.ref_handle());
  let source = actor.actor_ref().path().to_string();
  probe.fish_for_message(TIMEOUT, |message| {
    message.downcast_ref::<Info>().is_some_and(|event| event.log_source() == source && event.message() == expected)
  });
  probe.expect_msg(&"x");
}

#[test]
fn an_actor_must_log_auto_receive_messages_if_requested() {
  let mut system = debug_system("autoreceive", DebugSettings::defaults().with_autoreceive(true));
  let mut probe = debug_probe(&mut system);
  let actor = TestActorRef::new(&mut system, || TestLogActor);
  let path = actor.actor_ref().path().to_string();
  actor.tell(PoisonPill, system.dead_letters());
  probe.fish_for_message(TIMEOUT, |message| {
    message.downcast_ref::<Debug>().is_some_and(|event| {
      event.log_source() == path && event.message().starts_with("received AutoReceiveMessage Envelope(PoisonPill")
    })
  });
  system.run_until_idle();
  assert!(actor.is_terminated());
}
