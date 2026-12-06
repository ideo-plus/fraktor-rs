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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::logging::{ActorLogClass, Debug, Error, LogEvent};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, DebugSettings, Kill};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::supervision::{Directive, RestartLimit, RestartWindow, SupervisorStrategy};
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
  let settings = DebugSettings::defaults().with_lifecycle(true);
  let dispatchers = Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_owned(),
    kind: DispatcherKind::CallingThread,
  }]);
  let setup = ActorSystemSetup::empty().and(settings).and(dispatchers);
  ActorSystem::with_setup("lifecycle", Arc::new(ChannelBoundary::new()), setup)
}

/// Receives events until each of `expected` matched indexes has been seen,
/// skipping the events no matcher takes (Pekko's `expectMsgAllPF`).
fn expect_all_matching(probe: &mut TestProbe, expected: usize, pick: impl Fn(&Message) -> Option<usize>) {
  let mut seen = vec![false; expected];
  while seen.contains(&false) {
    let index = probe.fish_for_specific_message(TIMEOUT, &pick);
    seen[index] = true;
  }
}

fn debug_of<'a>(message: &'a Message, source: &str, class: Option<ActorLogClass>) -> Option<&'a Debug> {
  message
    .downcast_ref::<Debug>()
    .filter(|event| event.log_source() == source && (class.is_none() || event.actor_log_class() == class))
}

#[test]
fn an_actor_must_log_supervision_events_if_requested() {
  let mut system = lifecycle_system();
  let mut probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()).unwrap());
  let supervisor = TestActorRef::new(&mut system, || TestLogActor).actor_ref();
  let lname = supervisor.path().parent().to_string();
  let sname = supervisor.path().to_string();

  probe.fish_for_specific_message(TIMEOUT, |message| {
    debug_of(message, &lname, None).filter(|event| event.message().starts_with("now supervising")).map(|_| ())
  });

  TestActorRef::with_supervisor_and_name(&mut system, || TestLogActor, &supervisor, "none").unwrap();

  probe.fish_for_specific_message(TIMEOUT, |message| {
    debug_of(message, &sname, None).filter(|event| event.message().starts_with("now supervising")).map(|_| ())
  });
}

#[test]
fn an_actor_must_log_life_cycle_events_if_requested() {
  let mut system = lifecycle_system();
  let mut probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()).unwrap());
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Error>()).unwrap());
  let class = Some(ActorLogClass::of::<TestLogActor>());
  let started = started_prefix(class);

  let supervisor = TestActorRef::new(&mut system, || TestLogActor).actor_ref();
  let sname = supervisor.path().to_string();
  expect_all_matching(&mut probe, 2, |message| {
    let event = message.downcast_ref::<Debug>()?;
    if event.log_source() == sname && event.actor_log_class() == class && event.message().starts_with("started") {
      Some(0)
    } else if event.message().starts_with("now supervising") {
      Some(1)
    } else {
      None
    }
  });

  let actor =
    TestActorRef::with_supervisor_and_name(&mut system, || TestLogActor, &supervisor, "none").unwrap().actor_ref();
  let aname = actor.path().to_string();
  let supervising = format!("now supervising TestActor[{aname}]");
  expect_all_matching(&mut probe, 2, |message| {
    if debug_of(message, &aname, class).is_some_and(|event| event.message().starts_with(&started)) {
      Some(0)
    } else if debug_of(message, &sname, class).is_some_and(|event| event.message() == supervising) {
      Some(1)
    } else {
      None
    }
  });

  let killed = Arc::new(AtomicUsize::new(0));
  let counter = system.function_ref("countKilled", {
    let killed = Arc::clone(&killed);
    move |_: &ActorRef, message: Message| {
      if message.downcast_ref::<Error>().is_some_and(|event| event.cause_name() == Some("ActorKilledException")) {
        killed.fetch_add(1, Ordering::SeqCst);
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(counter), EventClass::of::<Error>()).unwrap());
  actor.tell(Kill, probe.ref_handle());
  expect_all_matching(&mut probe, 3, |message| {
    if message.downcast_ref::<Error>().is_some_and(|event| {
      event.log_source() == aname && event.cause_name() == Some("ActorKilledException") && event.message() == "Kill"
    }) {
      Some(0)
    } else if debug_of(message, &aname, class).is_some_and(|event| event.message() == "restarting") {
      Some(1)
    } else if debug_of(message, &aname, class).is_some_and(|event| event.message() == "restarted") {
      Some(2)
    } else {
      None
    }
  });

  system.run_until_idle();
  assert_eq!(killed.load(Ordering::SeqCst), 1, "Kill logs its ActorKilledException once");

  system.stop(&supervisor);
  expect_all_matching(&mut probe, 3, |message| {
    if debug_of(message, &aname, class).is_some_and(|event| event.message() == "stopped") {
      Some(0)
    } else if debug_of(message, &sname, class).is_some_and(|event| event.message() == "stopping") {
      Some(1)
    } else if debug_of(message, &sname, class).is_some_and(|event| event.message() == "stopped") {
      Some(2)
    } else {
      None
    }
  });
}

fn started_prefix(class: Option<ActorLogClass>) -> String {
  format!("started ({}", class.expect("the test actor has a log class").type_name())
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
