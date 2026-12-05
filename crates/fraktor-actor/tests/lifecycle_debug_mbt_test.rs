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

//! Replays the named runs of `specs/lifecycle_debug.qnt` on an actor system.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, LogEvent};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, DebugSettings, Kill};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::supervision::{Directive, RestartLimit, RestartWindow, SupervisorStrategy};
use fraktor_testkit::test_actor_ref::{TestActorRef, CALLING_THREAD_DISPATCHER_ID};
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
struct Line {
  source: String,
  line: String,
}

#[derive(Deserialize)]
struct Lifecycle {
  debug: bool,
  emitted: BTreeSet<Line>,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  lifecycle: Lifecycle,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  lifecycle_test: Vec<Step>,
  lifecycle_disabled_test: Vec<Step>,
  stopping_only_test: Vec<Step>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: BTreeSet<Line>,
  actual: BTreeSet<Line>,
}

struct Restarting;

impl Actor for Restarting {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {}

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(5), RestartWindow::Within(Duration::from_secs(5)))
      .with_decider(|_, _| Directive::Restart)
  }
}

#[derive(Default)]
struct Names {
  parent: Option<ActorRef>,
  child: Option<ActorRef>,
}

impl Names {
  /// Names the line the model gives `event`, or `None` when the model does
  /// not track it.
  fn classify(&self, guardian: &str, event: &Debug) -> Option<Line> {
    let parent = self.parent.as_ref()?;
    let source = event.log_source();
    let message = event.message();
    let child = self.child.as_ref();
    let (who, line) = if source == guardian && message == format!("now supervising {parent}") {
      ("guardian", "now supervising")
    } else if source == parent.path().to_string() {
      match message {
        | "stopping" | "stopped" => ("parent", message),
        | _ if message.starts_with("started (") => ("parent", "started"),
        | _ if child.is_some_and(|child| message == format!("now supervising {child}")) => {
          ("parent", "now supervising")
        },
        | _ => return None,
      }
    } else if child.is_some_and(|child| source == child.path().to_string()) {
      match message {
        | "restarting" | "restarted" | "stopped" => ("child", message),
        | _ if message.starts_with("started (") => ("child", "started"),
        | _ => return None,
      }
    } else {
      return None;
    };
    Some(Line { source: who.to_owned(), line: line.to_owned() })
  }
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let settings = DebugSettings::defaults().with_lifecycle(steps[0].lifecycle.debug);
  let dispatchers = Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_owned(),
    kind: DispatcherKind::CallingThread,
  }]);
  let setup = ActorSystemSetup::empty().and(settings).and(dispatchers);
  let mut system = ActorSystem::with_setup("lifecycleDebug", Arc::new(ChannelBoundary::new()), setup);
  let guardian = system.dead_letters().path().parent().with_child("user").to_string();
  let names = Arc::new(Mutex::new(Names::default()));
  let seen = Arc::new(Mutex::new(Vec::new()));
  let receiver = system.function_ref("captureLifecycleLogs", {
    let seen = Arc::clone(&seen);
    move |_: &ActorRef, message: Message| {
      if let Some(event) = message.downcast_ref::<Debug>() {
        seen.lock().unwrap().push(event.clone());
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(receiver), EventClass::of::<Debug>()).unwrap());
  let mut parent = None;
  for step in steps {
    match step.action.as_str() {
      | "initEnabled" | "initDisabled" | "initStoppingOnly" => {},
      | "spawn" => {
        let spawned = TestActorRef::new(&mut system, || Restarting);
        names.lock().unwrap().parent = Some(spawned.actor_ref());
        parent = Some(spawned);
      },
      | "spawnChild" => {
        let parent = parent.as_ref().expect("spawn precedes spawnChild").actor_ref();
        // The child's ref is known only once the spawn returns, so the
        // spawn's own lines are classified after it.
        let child = TestActorRef::with_supervisor_and_name(&mut system, || Restarting, &parent, "child").unwrap();
        names.lock().unwrap().child = Some(child.actor_ref());
      },
      | "kill" => {
        let child = names.lock().unwrap().child.clone().expect("spawnChild precedes kill");
        child.tell(Kill, system.dead_letters());
      },
      | "stop" => {
        let parent = parent.as_ref().expect("spawn precedes stop").actor_ref();
        system.stop(&parent);
      },
      | action => panic!("unrecognized lifecycle action {action}"),
    }
    system.run_until_idle();
    let events = std::mem::take(&mut *seen.lock().unwrap());
    let names = names.lock().unwrap();
    let actual: BTreeSet<Line> = events.iter().filter_map(|event| names.classify(&guardian, event)).collect();
    let model = step.lifecycle.emitted.clone();
    if actual != model {
      return Err(Difference { action: step.action.clone(), model, actual });
    }
  }
  Ok(())
}

#[test]
fn lifecycle_debug_replays_lifecycle_and_disabled_logging() {
  let traces: Traces = itf::from_str(include_str!("lifecycle_debug_traces.json")).unwrap();
  for trace in [traces.lifecycle_test, traces.lifecycle_disabled_test] {
    assert!(!trace.is_empty());
    replay(&trace).unwrap();
  }
}

#[test]
fn lifecycle_debug_rejects_the_stopping_only_logs() {
  let traces: Traces = itf::from_str(include_str!("lifecycle_debug_stopping_only_traces.json")).unwrap();
  let difference = replay(&traces.stopping_only_test).unwrap_err();
  assert_eq!(difference.action, "spawn");
  assert!(difference.model.is_empty());
  let expected: BTreeSet<Line> = [("guardian", "now supervising"), ("parent", "started")]
    .into_iter()
    .map(|(source, line)| Line { source: source.to_owned(), line: line.to_owned() })
    .collect();
  assert_eq!(difference.actual, expected);
}
