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

// #722: replays `specs/mailbox_creation_failure.qnt` traces (written by
// scripts/quint_run_fixtures.py). Each run creates an actor whose mailbox
// queue factory throws, as `SupervisorSpec.Mailbox` does, and records what an
// observer sees: what the creation returned, the recipe starting, the Error
// events, and Terminated. Each state of a trace is what had happened by then,
// so each is a prefix of what the replay records.

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{mpsc, Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, ActorCreationError, Props, Terminated};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::dispatch::{MessageQueue, MessageQueueFactory};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::setup::ActorSystemSetup;
use fraktor_actor_port::sync::LockFactory;
use serde::Deserialize;

const ERROR_MAILBOX: &str = "error-mailbox";

#[derive(Debug, PartialEq)]
struct DeliberateFailure;

type Log = Arc<Mutex<Vec<String>>>;

fn record(log: &Log, entry: impl Into<String>) {
  log.lock().unwrap().push(entry.into());
}

fn entries(log: &Log) -> Vec<String> {
  log.lock().unwrap().clone()
}

#[derive(Deserialize)]
struct State {
  log: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  child_test: Option<Vec<State>>,
  top_level_test: Option<Vec<State>>,
}

fn traces(fixture: &str) -> Traces {
  itf::from_str::<Traces>(fixture).expect("decode the mailbox creation failure traces")
}

struct ThrowingQueue;

impl MessageQueueFactory for ThrowingQueue {
  fn create_queue(&self, _: &dyn LockFactory) -> Arc<dyn MessageQueue> {
    std::panic::panic_any(DeliberateFailure)
  }
}

struct Recipe(Log);

impl Actor for Recipe {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {}

  fn pre_start(&mut self, _: &mut ActorContext<'_>) {
    record(&self.0, "started");
  }
}

type ContextAction = Box<dyn Fn(&mut ActorContext<'_>) + Send + Sync>;

struct Parent;

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    message.downcast_ref::<ContextAction>().expect("a context action")(context);
  }
}

struct Watcher(Log);

impl Actor for Watcher {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<Terminated>().is_some() {
      record(&self.0, "terminated");
    }
  }
}

/// Starts a system whose `error-mailbox` throws, with every Error event
/// recorded as its cause and the text after the actor's path.
fn system(name: &str, log: &Log) -> ActorSystem {
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind(ERROR_MAILBOX, MailboxKind::Custom(Arc::new(ThrowingQueue), MailboxSemantics::Unbounded));
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  let sink = Arc::clone(log);
  let listener = system.function_ref("mailbox-failure-errors", move |_: &ActorRef, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      let text = error.cause_message().unwrap_or_default();
      let text = text.split_once(": ").map_or(text, |(_, text)| text);
      record(&sink, format!("error:{}:{text}", error.cause_name().unwrap_or_default()));
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()).unwrap();
  system
}

fn recipe(log: &Log) -> Props {
  let log = Arc::clone(log);
  Props::new(move || Recipe(Arc::clone(&log))).with_mailbox(ERROR_MAILBOX)
}

/// Creates a child of a running parent through `ActorContext::actor_of`.
fn observe_child() -> Vec<String> {
  let log = Log::default();
  let mut system = system("MailboxCreationFailureChild", &log);
  let parent = system.actor_of(Props::new(|| Parent));
  system.run_until_idle();
  let (reply, outcome) = mpsc::channel();
  let props = recipe(&log);
  let action: ContextAction = Box::new(move |context| {
    reply.send(context.actor_of(props.clone(), "child")).unwrap();
  });
  parent.tell(action, parent.clone());
  system.run_until_idle();
  match outcome.try_recv() {
    | Ok(Ok(_)) => record(&log, "child:created"),
    | Ok(Err(ActorCreationError::Configuration(error)))
      if error.with_cause_ref::<DeliberateFailure, _>(|_| ()) == Ok(Some(())) =>
    {
      record(&log, "child:refused:configuration");
    },
    | Ok(Err(error)) => record(&log, format!("child:refused:{error}")),
    | Err(_) => record(&log, "child:panicked"),
  }
  entries(&log)
}

/// Creates a top-level actor through `ActorSystem::actor_of_named` and
/// watches it.
fn observe_top_level() -> Vec<String> {
  let log = Log::default();
  let mut system = system("MailboxCreationFailureTopLevel", &log);
  let watched = Arc::clone(&log);
  let watcher = system.actor_of(Props::new(move || Watcher(Arc::clone(&watched))));
  system.run_until_idle();
  let props = recipe(&log);
  match catch_unwind(AssertUnwindSafe(|| system.actor_of_named(props, "top"))) {
    | Ok(Ok(actor)) => {
      record(&log, "top:created");
      system.watch(&watcher, &actor);
      system.run_until_idle();
    },
    | Ok(Err(error)) => record(&log, format!("top:refused:{error}")),
    | Err(_) => record(&log, "top:panicked"),
  }
  entries(&log)
}

/// How what the observer saw differs from the run's states, or `None`.
fn difference(seen: &[String], states: &[State]) -> Option<String> {
  if let Some(state) = states.iter().find(|state| !seen.starts_with(&state.log)) {
    return Some(format!("the trace state {:?} is not what happened first: {seen:?}", state.log));
  }
  let last = &states.last().expect("the run has states").log;
  (seen != last.as_slice()).then(|| format!("the run ends at {last:?}, the system at {seen:?}"))
}

#[test]
fn mailbox_creation_failure_replay() {
  let traces = traces(include_str!("mailbox_creation_failure_traces.json"));
  if let Some(difference) = difference(&observe_child(), &traces.child_test.expect("childTest")) {
    panic!("childTest: {difference}");
  }
  if let Some(difference) = difference(&observe_top_level(), &traces.top_level_test.expect("topLevelTest")) {
    panic!("topLevelTest: {difference}");
  }
}

// Negative controls: each mutant, written by scripts/quint_run_fixtures.py,
// breaks one rule of the spec, and what the real system does is not its run.
#[test]
fn mailbox_creation_failure_replay_rejects_each_mutant() {
  for (mutant, fixture) in [
    ("child_panics", include_str!("mailbox_creation_failure_child_panics_traces.json")),
    ("top_level_panics", include_str!("mailbox_creation_failure_top_level_panics_traces.json")),
    ("runs_the_recipe", include_str!("mailbox_creation_failure_runs_the_recipe_traces.json")),
    ("creation_text", include_str!("mailbox_creation_failure_creation_text_traces.json")),
  ] {
    let traces = traces(fixture);
    let difference = match (traces.child_test, traces.top_level_test) {
      | (Some(states), None) => difference(&observe_child(), &states),
      | (None, Some(states)) => difference(&observe_top_level(), &states),
      | _ => panic!("{mutant}: a mutant replays one run"),
    };
    assert!(difference.as_deref().is_some_and(|text| text.starts_with("the trace state")), "{mutant}: {difference:?}");
  }
}
