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

//! `pekko.actor.debug.autoreceive` logs a `Terminated` as it arrives, before a
//! `watch_with` message replaces it, as `ActorCell.autoReceiveMessage` logs
//! before `receivedTerminated` (`actor/ActorCell.scala:587-593`).

use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, DebugSettings, Props};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::setup::ActorSystemSetup;
use fraktor_testkit::test_kit::TestProbe;

const TIMEOUT: Duration = Duration::from_secs(3);

struct Target;

impl Actor for Target {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {}
}

struct Watcher {
  target: ActorRef,
  report: ActorRef,
}

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    context.watch_with(&self.target, "gone");
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<&str>() == Some(&"gone") {
      context.tell(&self.report, "gone");
    }
  }
}

#[test]
fn a_terminated_replaced_by_a_watch_with_message_is_logged_as_auto_received() {
  let settings = DebugSettings::defaults().with_autoreceive(true);
  let mut system =
    ActorSystem::with_setup("autoreceive", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty().and(settings));
  system.event_stream().set_log_level(LogLevel::Debug);
  let mut probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()).unwrap());
  let target = system.actor_of(Props::new(|| Target));
  let report = probe.ref_handle();
  let watcher = system.actor_of(Props::new({
    let target = target.clone();
    move || Watcher { target: target.clone(), report: report.clone() }
  }));
  let source = watcher.path().to_string();

  system.stop(&target);
  probe.fish_for_message(TIMEOUT, |message| {
    message.downcast_ref::<Debug>().is_some_and(|event| {
      event.log_source() == source && event.message().starts_with("received AutoReceiveMessage Envelope(")
    })
  });
  probe.fish_for_message(TIMEOUT, |message| message.downcast_ref::<&str>() == Some(&"gone"));
}
