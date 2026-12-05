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

//! Replays the named runs of `specs/death_watch_debug.qnt` on an actor system.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::logging::{ActorLogClass, Debug, LogEvent};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, DebugSettings, Props};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::setup::ActorSystemSetup;
use fraktor_testkit::test_actor_ref::{TestActorRef, CALLING_THREAD_DISPATCHER_ID};
use serde::Deserialize;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum DebugDelta {
  Quiet,
  Registered,
  Removed,
}

#[derive(Deserialize)]
struct Registration {
  debug: bool,
  emitted: DebugDelta,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  registration: Registration,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  registration_changes_test: Vec<Step>,
  lifecycle_disabled_test: Vec<Step>,
  missing_logs_test: Vec<Step>,
}

#[derive(Debug, Eq, PartialEq)]
struct Record {
  message: String,
  class: Option<ActorLogClass>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Vec<Record>,
  actual: Vec<Record>,
}

struct Watchee;

impl Actor for Watchee {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {}
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let settings = DebugSettings::defaults().with_lifecycle(steps[0].registration.debug);
  let dispatchers = Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_owned(),
    kind: DispatcherKind::CallingThread,
  }]);
  let setup = ActorSystemSetup::empty().and(settings).and(dispatchers);
  let mut system = ActorSystem::with_setup("deathWatchDebug", Arc::new(ChannelBoundary::new()), setup);
  let watcher = TestActorRef::new(&mut system, || Watchee);
  let watchee = system.actor_of(Props::new(|| Watchee));
  let source = watchee.path().to_string();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let receiver = system.function_ref("captureWatchLogs", {
    let seen = Arc::clone(&seen);
    move |_: &ActorRef, message: Message| {
      if let Some(event) = message.downcast_ref::<Debug>() {
        if event.log_source() == source
          && (event.message().starts_with("now watched by") || event.message().starts_with("no longer watched by"))
        {
          seen.lock().unwrap().push(Record { message: event.message().to_owned(), class: event.actor_log_class() });
        }
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(receiver), EventClass::of::<Debug>()).unwrap());
  for step in steps {
    match step.action.as_str() {
      | "initEnabled" | "initDisabled" | "initMissingLogs" => {},
      | "addWatch" => {
        watcher.watch(&watchee);
      },
      | "removeWatch" => {
        watcher.unwatch(&watchee);
      },
      | action => panic!("unrecognized DeathWatch action {action}"),
    }
    system.run_until_idle();
    let line = match step.registration.emitted {
      | DebugDelta::Quiet => None,
      | DebugDelta::Registered => Some(format!("now watched by {}", watcher.actor_ref())),
      | DebugDelta::Removed => Some(format!("no longer watched by {}", watcher.actor_ref())),
    };
    let model: Vec<_> =
      line.into_iter().map(|message| Record { message, class: Some(ActorLogClass::of::<Watchee>()) }).collect();
    let actual = std::mem::take(&mut *seen.lock().unwrap());
    if actual != model {
      return Err(Difference { action: step.action.clone(), model, actual });
    }
  }
  Ok(())
}

#[test]
fn death_watch_debug_replays_watch_changes_and_disabled_logging() {
  let traces: Traces = itf::from_str(include_str!("death_watch_debug_traces.json")).unwrap();
  for trace in [traces.registration_changes_test, traces.lifecycle_disabled_test] {
    assert!(!trace.is_empty());
    replay(&trace).unwrap();
  }
}

#[test]
fn death_watch_debug_rejects_missing_watch_logs() {
  let traces: Traces = itf::from_str(include_str!("death_watch_debug_missing_logs_traces.json")).unwrap();
  let difference = replay(&traces.missing_logs_test).unwrap_err();
  assert_eq!(difference.action, "addWatch");
  assert!(difference.model.is_empty());
  assert_eq!(difference.actual.len(), 1);
  assert!(difference.actual[0].message.starts_with("now watched by Actor["));
  assert_eq!(difference.actual[0].class, Some(ActorLogClass::of::<Watchee>()));
}
