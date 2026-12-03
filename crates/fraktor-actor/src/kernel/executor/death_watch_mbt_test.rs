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

//! Replays runs of `specs/death_watch.qnt` on the executor (#739).
//!
//! The traces come from `tests/death_watch_traces.json`, written by
//! `scripts/quint_run_fixtures.py`; each state keeps the action that led to
//! it. The cells of the model are actors of one executor: `p` and its child
//! `c`, the outside watcher `w`, and `x`, stopped before the run starts; `d`
//! is dead letters. The inputs of the model are driven here: `watch` and
//! `unwatch` go through `Executor::watch` and `Executor::unwatch`, and
//! `beginStop` through `Executor::stop`. The deliveries, the end of a stop,
//! and the answers of closed mailboxes are the executor's own work, so the
//! replay compares the model with the executor wherever the executor has
//! nothing left to do: before each input and at the end of the run.
//!
//! What is compared: which cells have ended, whom each live cell watches,
//! whether `p` still holds the name of `c`, the `Terminated` notices each cell
//! received (watcher and watchee, in order), and the dead letters, by the kind
//! of message.
//!
//! Replayed are the runs from `init` that end with nothing left to deliver
//! (`closedWatchWitnessTest`, `parentT4WitnessTest`,
//! `parentNotWatchingWitnessTest`). `allActionsWitnessTest` is not replayed:
//! it lets an input in between a delivery and the handling of what it
//! queued, which the executor does in one run. The runs of the model's broken
//! modes stop before their actions are done, so the negative control runs
//! `parentNotWatchingWitnessTest` with `init` in the broken mode
//! `IgnoreDWNIfNotWatching`, which the executor must not replay.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  string::{String, ToString},
  vec::Vec,
};

use serde::Deserialize;

use super::death_watch_executor;
use crate::kernel::{
  actor::{Actor, ActorContext, AnyDeadLetter, DeadLetter, Props, SuppressedDeadLetter, Terminated},
  actor_ref::ActorRef,
  dispatch::SystemMessage,
  event::{EventClass, EventStreamBus},
  executor::Executor,
  message::Message,
  supervision::SupervisorStrategy,
  sync::Arc,
};

#[derive(Debug, Deserialize)]
struct Tag {
  tag: String,
}

#[derive(Debug, Deserialize)]
struct DeadEvent {
  tag: String,
  value: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  action: String,
  phase: BTreeMap<String, Tag>,
  watching: BTreeMap<String, BTreeSet<String>>,
  child_held: bool,
  delivered: Vec<(String, String, bool)>,
  dead_letters: Vec<DeadEvent>,
}

// Written by scripts/quint_run_fixtures.py. A mutant's fixture holds only
// some of the runs.
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  closed_watch_witness_test: Vec<Step>,
  parent_t4_witness_test: Vec<Step>,
  parent_not_watching_witness_test: Vec<Step>,
}

impl Traces {
  fn load(text: &str) -> Self {
    itf::from_str(text).expect("decode the death watch traces")
  }

  fn runs(self) -> Vec<(&'static str, Vec<Step>)> {
    [
      ("closedWatchWitnessTest", self.closed_watch_witness_test),
      ("parentT4WitnessTest", self.parent_t4_witness_test),
      ("parentNotWatchingWitnessTest", self.parent_not_watching_witness_test),
    ]
    .into_iter()
    .filter(|(_, steps)| !steps.is_empty())
    .collect()
  }
}

const CELLS: [&str; 3] = ["p", "c", "w"];

/// What the replay compares.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
  closed: BTreeSet<String>,
  watching: BTreeMap<String, BTreeSet<String>>,
  child_held: bool,
  delivered: Vec<(String, String)>,
  dead_letters: Vec<String>,
}

impl Observed {
  fn of_model(step: &Step) -> Self {
    let live = |cell: &&str| step.phase.get(*cell).is_some_and(|phase| phase.tag != "Closed");
    Self {
      closed: CELLS.iter().filter(|cell| !live(cell)).map(|cell| cell.to_string()).collect(),
      watching: CELLS
        .iter()
        .filter(|cell| live(cell))
        .map(|cell| (cell.to_string(), step.watching.get(*cell).cloned().unwrap_or_default()))
        .collect(),
      child_held: step.child_held,
      delivered: step.delivered.iter().map(|(watcher, watchee, _)| (watcher.clone(), watchee.clone())).collect(),
      dead_letters: step.dead_letters.iter().map(|event| std::format!("{}({})", event.tag, event.value)).collect(),
    }
  }
}

type Names = Arc<std::sync::Mutex<Vec<(ActorRef, &'static str)>>>;
type Delivered = Arc<std::sync::Mutex<Vec<(String, String)>>>;

fn name_of(names: &Names, target: &ActorRef) -> String {
  names
    .lock()
    .unwrap()
    .iter()
    .find_map(|(actor, name)| (actor == target).then(|| name.to_string()))
    .unwrap_or_else(|| String::from("unknown"))
}

/// A cell of the model: records each `Terminated` it receives.
struct Cell {
  name: &'static str,
  names: Names,
  delivered: Delivered,
}

impl Actor for Cell {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let watchee = name_of(&self.names, terminated.target());
      self.delivered.lock().unwrap().push((self.name.to_string(), watchee));
    }
  }
}

fn cell(name: &'static str, names: &Names, delivered: &Delivered) -> Props {
  let (names, delivered) = (names.clone(), delivered.clone());
  Props::new(move || Cell { name, names: names.clone(), delivered: delivered.clone() })
}

/// The kind of a dead letter, in the model's words.
fn dead_letter_kind(message: &Message) -> String {
  let event = AnyDeadLetter::from_message(message).expect("subscribed to both dead letter classes");
  let kind = match event.message().downcast_ref::<SystemMessage>() {
    | Some(SystemMessage::Watch { .. }) => "Watch",
    | Some(SystemMessage::Unwatch { .. }) => "Unwatch",
    | Some(SystemMessage::DeathWatchNotification { .. }) => "DWN",
    | Some(_) => "System",
    | None if event.message().downcast_ref::<Terminated>().is_some() => "DWN",
    | None => "Message",
  };
  let class = if matches!(event, AnyDeadLetter::Suppressed(_)) { "Suppressed" } else { "Dead" };
  std::format!("{class}({kind})")
}

struct World {
  executor: Executor,
  _bus: EventStreamBus,
  refs: BTreeMap<&'static str, ActorRef>,
  delivered: Delivered,
  dead_letters: Arc<std::sync::Mutex<Vec<String>>>,
}

impl World {
  fn new() -> Self {
    let executor = death_watch_executor();
    let bus = EventStreamBus::new();
    executor.set_dead_letter_bus(bus.downgrade());
    let names = Names::default();
    let delivered = Delivered::default();
    let p = executor.try_spawn_user(cell("p", &names, &delivered), Some("p")).unwrap();
    let c = executor.spawn_child(&p, cell("c", &names, &delivered), Some("c"), SupervisorStrategy::default_strategy());
    let w = executor.try_spawn_user(cell("w", &names, &delivered), Some("w")).unwrap();
    let x = executor.try_spawn_user(cell("x", &names, &delivered), Some("x")).unwrap();
    executor.run_until_idle();
    executor.stop(&x);
    executor.run_until_idle();
    let d = executor.dead_letters();
    let refs: BTreeMap<_, _> = [("p", p), ("c", c), ("w", w), ("x", x), ("d", d)].into_iter().collect();
    names.lock().unwrap().extend(refs.iter().map(|(name, actor)| (actor.clone(), *name)));

    let dead_letters = Arc::new(std::sync::Mutex::new(Vec::new()));
    let collector = executor.function_ref("deathWatchDeadLetters", {
      let dead_letters = dead_letters.clone();
      move |_: &ActorRef, message: Message| dead_letters.lock().unwrap().push(dead_letter_kind(&message))
    });
    bus.subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>()).unwrap();
    bus.subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>()).unwrap();
    Self { executor, _bus: bus, refs, delivered, dead_letters }
  }

  fn actor(&self, name: &str) -> &ActorRef {
    self.refs.get(name).unwrap_or_else(|| panic!("no actor {name}"))
  }

  /// The quoted names in an action, as in `watch("w", "x")`.
  fn arguments(action: &str) -> Vec<&str> {
    action.split('"').skip(1).step_by(2).collect()
  }

  /// Drives one input of the model. Returns false for an action the executor
  /// takes by itself.
  fn drive(&self, action: &str) -> bool {
    let args = Self::arguments(action);
    match action.split('(').next().unwrap_or(action) {
      | "watch" => self.executor.watch(self.actor(args[0]), self.actor(args[1])),
      | "unwatch" => self.executor.unwatch(self.actor(args[0]), self.actor(args[1])),
      | "beginStop" => self.executor.stop(self.actor(args[0])),
      | "init" | "deliverWatch" | "deliverUnwatch" | "deliverDWN" | "receiveTerminated" | "finishStop"
      | "routeClosed" => return false,
      | other => panic!("unknown death watch action {other}"),
    }
    self.executor.run_until_idle();
    true
  }

  fn observe(&self) -> Observed {
    let closed: BTreeSet<String> =
      CELLS.iter().filter(|cell| self.executor.is_actor_terminated(self.actor(cell))).map(|c| c.to_string()).collect();
    let watching = CELLS
      .iter()
      .filter(|cell| !closed.contains(**cell))
      .map(|cell| {
        let watched = self
          .refs
          .iter()
          .filter(|(_, target)| self.executor.is_watching(self.actor(cell), target))
          .map(|(name, _)| name.to_string())
          .collect();
        (cell.to_string(), watched)
      })
      .collect();
    Observed {
      closed,
      watching,
      child_held: self.executor.child_of(self.actor("p"), "c").is_some(),
      delivered: self.delivered.lock().unwrap().clone(),
      dead_letters: self.dead_letters.lock().unwrap().clone(),
    }
  }
}

fn is_input(action: &str) -> bool {
  ["watch(", "unwatch(", "beginStop("].iter().any(|input| action.starts_with(input))
}

/// Replays one run and returns the first point where the executor and the
/// model differ.
fn replay(run: &str, steps: &[Step]) -> Result<(), String> {
  let world = World::new();
  for (index, step) in steps.iter().enumerate() {
    let driven = world.drive(&step.action);
    assert_eq!(driven, is_input(&step.action), "{run}: {} is an input exactly when it is driven", step.action);
    if steps.get(index + 1).is_some_and(|next| !is_input(&next.action)) {
      continue;
    }
    let expected = Observed::of_model(step);
    let observed = world.observe();
    if observed != expected {
      return Err(std::format!(
        "{run}, state {index} after {}: model {expected:?}, executor {observed:?}",
        step.action
      ));
    }
  }
  Ok(())
}

#[test]
fn death_watch_runs_replay_on_the_executor() {
  let runs = Traces::load(include_str!("../../../tests/death_watch_traces.json")).runs();
  assert_eq!(runs.len(), 3, "every replayed run is in the fixture");
  for (run, steps) in runs {
    replay(run, &steps).unwrap_or_else(|difference| panic!("{difference}"));
  }
  for (run, steps) in
    Traces::load(include_str!("../../../tests/death_watch_ignore_dwn_if_not_watching_traces.json")).runs()
  {
    replay(run, &steps).unwrap_or_else(|difference| panic!("{difference}"));
  }
}

// Negative control: a parent that does not watch its child and skips the
// child's notice keeps the child's name; the executor frees it.
#[test]
fn death_watch_replay_rejects_the_ignore_dwn_if_not_watching_mode() {
  let runs = Traces::load(include_str!("../../../tests/death_watch_ignore_dwn_if_not_watching_traces.json")).runs();
  assert_eq!(runs.len(), 1);
  for (run, steps) in runs {
    let difference = replay(run, &steps).expect_err("the executor rejects the broken mode");
    assert!(difference.contains("child_held: true"), "{run} differs in the child's name: {difference}");
  }
}
