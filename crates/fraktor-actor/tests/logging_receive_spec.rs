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

use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::logging::{ActorLogClass, Debug, LogEvent};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, DebugSettings};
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
