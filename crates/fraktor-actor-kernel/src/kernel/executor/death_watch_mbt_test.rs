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
//! it. The cells of the model are actors of two executors, each the executor
//! of one actor system: `p` and its child `c`, the outside watcher `w`, and
//! `x`, stopped before the run starts, are of the first; `o` is of the other
//! (#449). `d` is the first one's dead letters. The inputs of the model are
//! driven here, on the executor of the actor that acts: `watch` and `unwatch`
//! go through `Executor::watch` and `Executor::unwatch`, `beginStop` through
//! `Executor::stop`, and `restart` is a failure of `p` in `receive`, which its
//! supervisor answers with a restart that runs the default `pre_restart`
//! (#400). The deliveries, the end of a stop, and the answers of closed
//! mailboxes are the executors' own work, so the replay compares the model
//! with the executors wherever they have nothing left to do: before each
//! input and at the end of the run.
//!
//! What is compared: which cells have ended, whom each live cell watches,
//! whether `p` still holds the name of `c`, the `Terminated` notices each cell
//! received (watcher and watchee, in order), and the dead letters, by the kind
//! of message.
//!
//! Replayed are the runs from `init` that end with nothing left to deliver
//! (`closedWatchWitnessTest`, `parentT4WitnessTest`,
//! `parentNotWatchingWitnessTest`, `crossSystemWatchWitnessTest`,
//! `preRestartWitnessTest`, `uidClashRecreatedChildIsWatchedAfreshTest`
//! (where `p` creates `c` again under its old name after its restart and the
//! replay drives that as `Executor::spawn_child`, #1542),
//! `externalDwnIgnoredWhenNotWatchingTest`, `unwatchRewatchWitnessTest`,
//! `externalWatcherNotifiedOnStopTest`, and
//! `externalDwnIgnoredWhileTerminatedQueuedTest`). `allActionsWitnessTest` is not replayed: it lets
//! an input in between a delivery and the handling of what it queued, which
//! the executor does in one run.
//!
//! The negative controls replay runs of the model's broken modes, which the
//! executors must reject at the state after the action each control names,
//! on the difference it names (#969): `parentNotWatchingWitnessTest` with
//! `init` in the mode `IgnoreDWNIfNotWatching`, the spec's own runs of
//! the modes before #449 (`foreignWatchAnsweredAsClosedTest`), before #400
//! (`preRestartKeepsWatchTest`), before #1166 (`dropExternalWatchersOnStopTest`),
//! before #1309 (`externalDwnWhenNotWatchingTest`), and #1916
//! (`deliverExternalDwnWhileTerminatedQueuedTest`, comparing queued normal
//! `Terminated` counts while the watcher's normal mailbox is suspended).

use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet},
  string::{String, ToString},
  vec::Vec,
};

use serde::Deserialize;

use super::death_watch_executor;
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::supervision::SupervisorStrategy,
  actor::{Actor, ActorContext, AnyDeadLetter, DeadLetter, Props, SuppressedDeadLetter, Terminated},
  dispatch::{Mailbox, SystemMessage},
  event::{EventClass, EventStreamBus},
  executor::Executor,
  message::Message,
  sync::Arc,
  tests::{assert_all_rejected, UnwindCatcher},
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
  normal: BTreeMap<String, usize>,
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
  cross_system_watch_witness_test: Vec<Step>,
  pre_restart_witness_test: Vec<Step>,
  uid_clash_recreated_child_is_watched_afresh_test: Vec<Step>,
  external_dwn_ignored_when_not_watching_test: Vec<Step>,
  unwatch_rewatch_witness_test: Vec<Step>,
  external_watcher_notified_on_stop_test: Vec<Step>,
  external_dwn_ignored_while_terminated_queued_test: Vec<Step>,
  ignore_dwn_if_not_watching_test: Vec<Step>,
  foreign_watch_answered_as_closed_test: Vec<Step>,
  pre_restart_keeps_watch_test: Vec<Step>,
  drop_external_watchers_on_stop_test: Vec<Step>,
  external_dwn_when_not_watching_test: Vec<Step>,
  deliver_external_dwn_while_terminated_queued_test: Vec<Step>,
  drop_terminated_on_deliver_dwn_test: Vec<Step>,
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
      ("crossSystemWatchWitnessTest", self.cross_system_watch_witness_test),
      ("preRestartWitnessTest", self.pre_restart_witness_test),
      ("uidClashRecreatedChildIsWatchedAfreshTest", self.uid_clash_recreated_child_is_watched_afresh_test),
      ("externalDwnIgnoredWhenNotWatchingTest", self.external_dwn_ignored_when_not_watching_test),
      ("unwatchRewatchWitnessTest", self.unwatch_rewatch_witness_test),
      ("externalWatcherNotifiedOnStopTest", self.external_watcher_notified_on_stop_test),
      ("externalDwnIgnoredWhileTerminatedQueuedTest", self.external_dwn_ignored_while_terminated_queued_test),
      ("ignoreDwnIfNotWatchingTest", self.ignore_dwn_if_not_watching_test),
      ("foreignWatchAnsweredAsClosedTest", self.foreign_watch_answered_as_closed_test),
      ("preRestartKeepsWatchTest", self.pre_restart_keeps_watch_test),
      ("dropExternalWatchersOnStopTest", self.drop_external_watchers_on_stop_test),
      ("externalDwnWhenNotWatchingTest", self.external_dwn_when_not_watching_test),
      ("deliverExternalDwnWhileTerminatedQueuedTest", self.deliver_external_dwn_while_terminated_queued_test),
      ("dropTerminatedOnDeliverDwnTest", self.drop_terminated_on_deliver_dwn_test),
    ]
    .into_iter()
    .filter(|(_, steps)| !steps.is_empty())
    .collect()
  }
}

const CELLS: [&str; 4] = ["p", "c", "w", "o"];

/// What the replay compares.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
  closed: BTreeSet<String>,
  watching: BTreeMap<String, BTreeSet<String>>,
  child_held: bool,
  queued_terminated: BTreeMap<String, usize>,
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
      queued_terminated: CELLS
        .iter()
        .filter(|cell| live(cell))
        .map(|cell| (cell.to_string(), step.normal.get(*cell).copied().unwrap_or(0)))
        .collect(),
      delivered: step.delivered.iter().map(|(watcher, watchee, _)| (watcher.clone(), watchee.clone())).collect(),
      dead_letters: step.dead_letters.iter().map(|event| std::format!("{}({})", event.tag, event.value)).collect(),
    }
  }

  /// Whether `watcher` received the `Terminated` of `watchee`.
  fn received(&self, watcher: &str, watchee: &str) -> bool {
    self.delivered.iter().any(|(by, of)| by == watcher && of == watchee)
  }

  /// Number of queued normal messages (pending `Terminated`) in `watcher`.
  fn queued(&self, watcher: &str) -> usize {
    self.queued_terminated.get(watcher).copied().unwrap_or(0)
  }
}

/// The first state at which a replay differs from its model.
#[derive(Debug)]
struct Divergence {
  run: String,
  index: usize,
  action: String,
  model: Observed,
  executor: Observed,
}

impl Divergence {
  fn describe(&self) -> String {
    std::format!(
      "{}, state {} after {}: model {:?}, executor {:?}",
      self.run,
      self.index,
      self.action,
      self.model,
      self.executor
    )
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

/// The message that makes a cell fail, for the model's `restart`.
const FAIL: &str = "fail";

impl Actor for Cell {
  fn receive(
    &mut self,
    _context: &mut ActorContext<'_>,
    message: Message,
  ) -> core::result::Result<(), crate::kernel::actor::supervision::ActorError> {
    assert!(message != FAIL, "{} fails (expected)", self.name);
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let watchee = name_of(&self.names, terminated.target());
      self.delivered.lock().unwrap().push((self.name.to_string(), watchee));
    };
    Ok(())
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
  other: Executor,
  _bus: EventStreamBus,
  refs: BTreeMap<&'static str, ActorRef>,
  names: Names,
  delivered: Delivered,
  dead_letters: Arc<std::sync::Mutex<Vec<String>>>,
}

impl World {
  fn new() -> Self {
    let executor = death_watch_executor();
    executor.set_failure_catcher(Arc::new(UnwindCatcher));
    let other = death_watch_executor();
    let bus = EventStreamBus::new();
    executor.set_dead_letter_bus(bus.downgrade());
    other.set_dead_letter_bus(bus.downgrade());
    let names = Names::default();
    let delivered = Delivered::default();
    let p = executor.try_spawn_user(cell("p", &names, &delivered), Some("p")).unwrap();
    let c = executor.spawn_child(&p, cell("c", &names, &delivered), Some("c"), SupervisorStrategy::default_strategy());
    let w = executor.try_spawn_user(cell("w", &names, &delivered), Some("w")).unwrap();
    let x = executor.try_spawn_user(cell("x", &names, &delivered), Some("x")).unwrap();
    let o = other.try_spawn_user(cell("o", &names, &delivered), Some("o")).unwrap();
    executor.run_until_idle();
    other.run_until_idle();
    executor.stop(&x);
    executor.run_until_idle();
    let d = executor.dead_letters();
    let refs: BTreeMap<_, _> = [("p", p), ("c", c), ("w", w), ("x", x), ("d", d), ("o", o)].into_iter().collect();
    names.lock().unwrap().extend(refs.iter().map(|(name, actor)| (actor.clone(), *name)));

    let dead_letters = Arc::new(std::sync::Mutex::new(Vec::new()));
    let collector = executor.function_ref("deathWatchDeadLetters", {
      let dead_letters = dead_letters.clone();
      move |_: Option<&ActorRef>, message: Message| dead_letters.lock().unwrap().push(dead_letter_kind(&message))
    });
    bus.subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>());
    bus.subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>());
    Self { executor, other, _bus: bus, refs, names, delivered, dead_letters }
  }

  /// The executor of the actor system `name` is in.
  fn executor_of(&self, name: &str) -> &Executor {
    if name == "o" {
      &self.other
    } else {
      &self.executor
    }
  }

  /// Runs both executors until neither has anything left to do. A message
  /// between the systems is handled in the next round; the longest chain the
  /// model drives is a `Watch` to the other system and its notice back.
  fn settle(&self) {
    for _ in 0..3 {
      self.executor.run_until_idle();
      self.other.run_until_idle();
    }
  }

  fn actor(&self, name: &str) -> &ActorRef {
    self.refs.get(name).unwrap_or_else(|| panic!("no actor {name}"))
  }

  /// The quoted names in an action, as in `watch("w", "x")`.
  fn arguments(action: &str) -> Vec<&str> {
    action.split('"').skip(1).step_by(2).collect()
  }

  fn suspend_normal(&self, name: &str) {
    let mailbox = self.executor_of(name).mailbox_of(self.actor(name)).expect("live cell has a mailbox");
    assert!(mailbox.suspend(), "{name} mailbox suspends");
  }

  fn resume_normal(&self, name: &str) {
    let mailbox = self.executor_of(name).mailbox_of(self.actor(name)).expect("live cell has a mailbox");
    assert!(mailbox.resume(), "{name} mailbox resumes");
    Mailbox::schedule(&mailbox);
    self.settle();
  }

  /// Drives one input of the model. Returns false for an action the executor
  /// takes by itself.
  fn drive(&mut self, action: &str) -> bool {
    let args = Self::arguments(action);
    match action.split('(').next().unwrap_or(action) {
      | "watch" | "watchForeignClosedFault" => {
        self.executor_of(args[0]).watch(self.actor(args[0]), self.actor(args[1]))
      },
      | "unwatch" => self.executor_of(args[0]).unwatch(self.actor(args[0]), self.actor(args[1])),
      | "beginStop" => self.executor_of(args[0]).stop(self.actor(args[0])),
      | "restart" | "restartKeepWatchFault" => self.actor(args[0]).tell(FAIL, self.actor("d").clone()),
      | "injectExternalDWN" => {
        self.actor(args[0]).send_death_watch_notification(self.actor(args[1]), true, false);
      },
      // `p` creates `c` again under its old name (#1542, UidClashTest): a new
      // incarnation, which the model numbers with a new UID.
      | "recreateChild" => {
        let child = self.executor.spawn_child(
          self.actor("p"),
          cell("c", &self.names, &self.delivered),
          Some("c"),
          SupervisorStrategy::default_strategy(),
        );
        self.names.lock().unwrap().push((child.clone(), "c"));
        self.refs.insert("c", child);
      },
      | "init"
      | "deliverWatch"
      | "deliverUnwatch"
      | "deliverDWN"
      | "deliverDwnIgnoreIfNotWatchingFault"
      | "deliverDwnWhenNotWatchingFault"
      | "deliverDwnDropTerminatedFault"
      | "receiveTerminated"
      | "finishStop"
      | "finishStopDropExternalWatchersFault"
      | "routeClosed" => return false,
      | other => panic!("unknown death watch action {other}"),
    }
    self.settle();
    true
  }

  fn observe(&self) -> Observed {
    let closed: BTreeSet<String> = CELLS
      .iter()
      .filter(|cell| self.executor_of(cell).is_actor_terminated(self.actor(cell)))
      .map(|c| c.to_string())
      .collect();
    let watching = CELLS
      .iter()
      .filter(|cell| !closed.contains(**cell))
      .map(|cell| {
        let watched = self
          .refs
          .iter()
          .filter(|(_, target)| self.executor_of(cell).is_watching(self.actor(cell), target))
          .map(|(name, _)| name.to_string())
          .collect();
        (cell.to_string(), watched)
      })
      .collect();
    let queued_terminated = CELLS
      .iter()
      .filter(|cell| !closed.contains(**cell))
      .map(|cell| {
        let queued =
          self.executor_of(cell).mailbox_of(self.actor(cell)).map_or(0, |mailbox| mailbox.number_of_messages());
        (cell.to_string(), queued)
      })
      .collect();
    Observed {
      closed,
      watching,
      child_held: self.executor.child_of(self.actor("p"), "c").is_some(),
      queued_terminated,
      delivered: self.delivered.lock().unwrap().clone(),
      dead_letters: self.dead_letters.lock().unwrap().clone(),
    }
  }
}

fn is_input(action: &str) -> bool {
  [
    "watch(",
    "watchForeignClosedFault(",
    "unwatch(",
    "beginStop(",
    "restart(",
    "restartKeepWatchFault(",
    "recreateChild",
    "injectExternalDWN(",
  ]
  .iter()
  .any(|input| action.starts_with(input))
}

/// If the input at `index` is followed by `deliverDWN(actor)` that leaves a
/// queued normal `Terminated` without running `receiveTerminated(actor)` before
/// the next input (or end of run), returns `Some(actor)` so the replay suspends
/// `actor`'s normal mailbox and compares `queued_terminated` (#1916).
fn suspended_watcher_for(steps: &[Step], index: usize) -> Option<&str> {
  if !is_input(&steps[index].action) {
    return None;
  }
  let end = steps[index + 1..].iter().position(|s| is_input(&s.action)).map_or(steps.len(), |o| index + 1 + o);
  let last = &steps[end - 1];
  CELLS.into_iter().find(|cell| last.normal.get(*cell).copied().unwrap_or(0) > 0)
}

/// Replays one run and returns the first point where the executors and the
/// model differ.
fn replay(run: &str, steps: &[Step]) -> Result<(), Box<Divergence>> {
  let mut world = World::new();
  let mut suspended: Option<&str> = None;
  for (index, step) in steps.iter().enumerate() {
    if suspended.is_none() {
      if let Some(watcher) = suspended_watcher_for(steps, index) {
        world.suspend_normal(watcher);
        suspended = Some(watcher);
      }
    }
    let driven = world.drive(&step.action);
    assert_eq!(driven, is_input(&step.action), "{run}: {} is an input exactly when it is driven", step.action);
    if let Some(watcher) = suspended {
      if step.action.starts_with("receiveTerminated(") && World::arguments(&step.action).first() == Some(&watcher) {
        world.resume_normal(watcher);
        suspended = None;
      }
    }
    let next_resumes = suspended.is_some_and(|watcher| {
      steps.get(index + 1).is_some_and(|next| {
        next.action.starts_with("receiveTerminated(") && World::arguments(&next.action).first() == Some(&watcher)
      })
    });
    if !next_resumes && steps.get(index + 1).is_some_and(|next| !is_input(&next.action)) {
      continue;
    }
    let model = Observed::of_model(step);
    let executor = world.observe();
    if executor != model {
      return Err(Box::new(Divergence { run: run.to_string(), index, action: step.action.clone(), model, executor }));
    }
  }
  Ok(())
}

#[test]
fn death_watch_runs_replay_on_the_executor() {
  let runs = Traces::load(include_str!("../../../../fraktor-actor/tests/death_watch_traces.json")).runs();
  assert_eq!(runs.len(), 10, "every replayed run is in the fixture");
  for (run, steps) in runs {
    replay(run, &steps).unwrap_or_else(|divergence| panic!("{}", divergence.describe()));
  }
}

/// A run of a broken mode of the model, which the executors must reject at
/// the state after `at`, where `differs(model, executor)` holds. A rejection
/// anywhere else does not show that the executors keep the rule the mode
/// breaks (#969).
struct Control {
  name: &'static str,
  traces: &'static str,
  at: &'static str,
  differs: fn(&Observed, &Observed) -> bool,
}

impl Control {
  fn verdict(&self) -> Result<(), String> {
    let runs = Traces::load(self.traces).runs();
    let [(run, steps)] = runs.as_slice() else {
      return Err(std::format!("{}: expected one run in the fixture, got {}", self.name, runs.len()));
    };
    match replay(run, steps) {
      | Err(divergence) if divergence.action == self.at && (self.differs)(&divergence.model, &divergence.executor) => {
        Ok(())
      },
      | Err(divergence) => Err(std::format!(
        "{}: expected a rejection after {} on the difference it names, got {}",
        self.name,
        self.at,
        divergence.describe()
      )),
      | Ok(()) => Err(std::format!("{}: expected a rejection after {}, but {run} replayed", self.name, self.at)),
    }
  }
}

#[test]
fn death_watch_replay_rejects_the_broken_modes_as_named() {
  let controls = [
    // A parent that does not watch its child and skips the child's notice
    // keeps the child's name; the executor frees it.
    Control {
      name: "ignore_dwn_if_not_watching",
      traces: include_str!("../../../../fraktor-actor/tests/death_watch_ignore_dwn_if_not_watching_traces.json"),
      at: r#"deliverDwnIgnoreIfNotWatchingFault("p")"#,
      differs: |model, executor| model.child_held && !executor.child_held,
    },
    // Before #449 a watch of a cell of another system was answered as from
    // a closed target; the executors tell `w` nothing while `o` is alive.
    Control {
      name: "foreign_watch",
      traces: include_str!("../../../../fraktor-actor/tests/death_watch_foreign_watch_traces.json"),
      at: r#"receiveTerminated("w")"#,
      differs: |model, executor| model.received("w", "o") && !executor.received("w", "o"),
    },
    // Before #400 the default pre_restart stopped a watched child without
    // unwatching it; the restarted parent gets no Terminated of that child.
    Control {
      name: "no_unwatch",
      traces: include_str!("../../../../fraktor-actor/tests/death_watch_no_unwatch_traces.json"),
      at: r#"receiveTerminated("p")"#,
      differs: |model, executor| model.received("p", "c") && !executor.received("p", "c"),
    },
  ];
  assert_all_rejected(controls.iter().map(Control::verdict));
}

#[test]
fn death_watch_replay_rejects_drop_external_watchers_on_stop() {
  // Before #1166 finishStop omitted DWN to external watchers; the executor
  // delivers Terminated("c") to external watcher "w".
  let control = Control {
    name: "drop_external_watchers_on_stop",
    traces: include_str!("../../../../fraktor-actor/tests/death_watch_drop_external_watchers_on_stop_traces.json"),
    at: r#"deliverDWN("w")"#,
    differs: |model, executor| !model.received("w", "c") && executor.received("w", "c"),
  };
  assert_all_rejected([control.verdict()]);
}

#[test]
fn death_watch_replay_rejects_external_dwn_when_not_watching() {
  // Direct external DWN to a non-watching actor must not enqueue Terminated
  // (#1309, #1792); the executor ignores it.
  let control = Control {
    name: "external_dwn_when_not_watching",
    traces: include_str!("../../../../fraktor-actor/tests/death_watch_external_dwn_when_not_watching_traces.json"),
    at: r#"receiveTerminated("w")"#,
    differs: |model, executor| model.received("w", "x") && !executor.received("w", "x"),
  };
  assert_all_rejected([control.verdict()]);
}

#[test]
fn death_watch_replay_rejects_deliver_external_dwn_while_terminated_queued() {
  // External DWN while a prior Terminated is already queued in `w`'s normal
  // mailbox must not enqueue a second Terminated (#1916); the executor keeps
  // `queued_terminated["w"] == 1`, rejecting the mutant that enqueues 2.
  let control = Control {
    name: "deliver_external_dwn_while_terminated_queued",
    traces: include_str!(
      "../../../../fraktor-actor/tests/death_watch_deliver_external_dwn_while_terminated_queued_traces.json"
    ),
    at: r#"deliverDwnWhenNotWatchingFault("w")"#,
    differs: |model, executor| model.queued("w") == 2 && executor.queued("w") == 1,
  };
  assert_all_rejected([control.verdict()]);
}

#[test]
fn death_watch_replay_rejects_drop_terminated_on_deliver_dwn() {
  // #1922 (EARS-DW-017): deliverDWN must enqueue Terminated("c") for watcher
  // "w" when "c" stops; the executor delivers Terminated("c") to "w",
  // rejecting the mutant that drops it on deliverDWN.
  let control = Control {
    name: "drop_terminated_on_deliver_dwn",
    traces: include_str!("../../../../fraktor-actor/tests/death_watch_drop_terminated_on_deliver_dwn_traces.json"),
    at: r#"deliverDwnDropTerminatedFault("w")"#,
    differs: |model, executor| !model.received("w", "c") && executor.received("w", "c"),
  };
  assert_all_rejected([control.verdict()]);
}
