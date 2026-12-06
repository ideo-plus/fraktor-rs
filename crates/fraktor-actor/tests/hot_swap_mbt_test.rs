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

// Replays the runs of `specs/hot_swap.qnt` (#1539) from the fixture
// `hot_swap_traces.json` (written by scripts/quint_run_fixtures.py) on a real
// actor under the user guardian.
//
// The actor's behaviours are numbered as in the spec: its initial `receive` is
// 0, and the frames it installs are 1 to 4. Every behaviour handles a `Turn`
// the same way: it records its own number, makes the turn's `become` and
// `unbecome` calls, and then returns, or panics to be restarted or resumed.
// The guardian's decider reads the panic: "resume" resumes, anything else
// restarts.
//
// A delivery in the spec is several steps (`beginReceiveWith`, the calls, and
// how it ends), so the replay gathers a turn's calls and sends one `Turn` at
// the step that ends it (`finishReceive`, `failAndRestartWith`,
// `failAndResume`, or the end of the run). The constructor's `become` calls
// (`ctorBecomeWith`) run in `pre_start`, which the port runs where Pekko runs
// the constructor's code, and again after a restart. The replay reads every
// construction's calls from the run before it starts.
//
// At each step that ends a turn, at `finishConstructWith`, at `stopActor`, and
// at the end of the run, the replay compares the behaviour that handled the
// last message (`lastDispatched`), the number of restarts (`incarnation`), and
// whether the actor has stopped.
//
// The negative control replays runs of six mutants of the spec, each taking one
// defect's branch on every step: `become(_, discardOld = true)` drops every
// frame below, `become(_, discardOld = false)` replaces the head, finishing the
// constructor puts the initial behaviour above the constructor's `become`, a
// restart keeps the stack, a message goes to the initial behaviour, and a
// resume drops the stack. The actor must reject each at a step it compares.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::supervision::{Directive, GuardianSupervisorStrategy, SupervisorStrategy};
use serde::Deserialize;

const RESUME: &str = "resume";
const RESTART: &str = "restart";

#[derive(Clone, Copy, Debug)]
enum Call {
  Become { behavior: u8, discard_old: bool },
  Unbecome,
}

#[derive(Clone, Copy)]
enum End {
  Return,
  Panic(&'static str),
}

/// One message: the calls its behaviour makes, and how it ends.
#[derive(Clone)]
struct Turn {
  calls: Vec<Call>,
  end: End,
}

/// What the actor and the replay share.
#[derive(Default)]
struct Shared {
  /// The calls of each construction, in order.
  constructions: Mutex<VecDeque<Vec<Call>>>,
  /// The number of each behaviour that handled a `Turn`, in order.
  dispatched: Mutex<Vec<u8>>,
  /// The instances the recipe built, less one.
  incarnation: AtomicI64,
}

fn make(calls: &[Call], context: &mut ActorContext<'_>, shared: &Arc<Shared>) {
  for call in calls {
    match *call {
      | Call::Become { behavior: number, discard_old: true } => context.change_behavior(behavior(number, shared)),
      | Call::Become { behavior: number, discard_old: false } => context.push_behavior(behavior(number, shared)),
      | Call::Unbecome => context.pop_behavior(),
    }
  }
}

fn handle(number: u8, shared: &Arc<Shared>, context: &mut ActorContext<'_>, message: &Message) {
  let Some(turn) = message.downcast_ref::<Turn>() else {
    return;
  };
  shared.dispatched.lock().unwrap().push(number);
  make(&turn.calls, context, shared);
  if let End::Panic(reason) = turn.end {
    panic!("{reason}");
  }
}

fn behavior(number: u8, shared: &Arc<Shared>) -> impl FnMut(&mut ActorContext<'_>, Message) + Send + 'static {
  let shared = Arc::clone(shared);
  move |context: &mut ActorContext<'_>, message: Message| handle(number, &shared, context, &message)
}

/// Behaviour 0, whose constructor's calls run in `pre_start`.
struct Swapper(Arc<Shared>);

impl Actor for Swapper {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    let calls = self.0.constructions.lock().unwrap().pop_front().expect("the run constructs the actor this often");
    make(&calls, context, &self.0);
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    handle(0, &self.0, context, &message);
  }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  phase: String,
  incarnation: i64,
  last_dispatched: i64,
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
  stopped: bool,
  incarnation: i64,
  last_dispatched: i64,
}

impl Row {
  fn expected(&self) -> Observed {
    Observed { stopped: self.phase == "Stopped", incarnation: self.incarnation, last_dispatched: self.last_dispatched }
  }

  fn name(&self) -> &str {
    self.action.split('(').next().unwrap_or(&self.action)
  }

  /// The call a `ctorBecomeWith` or `becomeInReceiveWith` row makes.
  fn call(&self) -> Call {
    let arguments: Vec<&str> = self
      .action
      .split_once('(')
      .map_or("", |(_, rest)| rest.trim_end_matches(')'))
      .split(',')
      .map(str::trim)
      .collect();
    match (self.name(), arguments.as_slice()) {
      | ("ctorBecomeWith" | "becomeInReceiveWith", [_, behavior, discard_old]) => Call::Become {
        behavior: behavior.parse().unwrap_or_else(|_| panic!("`{}` names no behaviour", self.action)),
        discard_old: *discard_old == "true",
      },
      | ("unbecomeInReceiveWith", _) => Call::Unbecome,
      | _ => panic!("`{}` makes no call", self.action),
    }
  }
}

/// The calls of each construction of the run: the `ctorBecomeWith` rows before
/// each `finishConstructWith`.
fn constructions(rows: &[Row]) -> VecDeque<Vec<Call>> {
  let mut all = VecDeque::new();
  let mut calls = Vec::new();
  for row in rows {
    match row.name() {
      | "ctorBecomeWith" => calls.push(row.call()),
      | "finishConstructWith" => all.push_back(std::mem::take(&mut calls)),
      | _ => {},
    }
  }
  all
}

struct World {
  system: ActorSystem,
  shared: Arc<Shared>,
  actor: Option<ActorRef>,
  /// The calls of the turn that has begun and not ended.
  turn: Option<Vec<Call>>,
}

impl World {
  fn new(shared: Arc<Shared>) -> Self {
    let strategy = || {
      SupervisorStrategy::one_for_one(100).with_decider(|_, cause| {
        if cause.message().is_some_and(|message| message.contains(RESUME)) {
          Directive::Resume
        } else {
          Directive::Restart
        }
      })
    };
    let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(strategy));
    let system = ActorSystem::with_setup_and_failure_catcher(
      "HotSwapMbt",
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    attach_wait_driver(&system);
    Self { system, shared, actor: None, turn: None }
  }

  fn actor(&self) -> &ActorRef {
    self.actor.as_ref().expect("the run constructs the actor before it sends")
  }

  fn send(&mut self, end: End) {
    let calls = self.turn.take().expect("a turn has begun");
    self.actor().tell(Turn { calls, end }, self.system.dead_letters());
    self.system.run_until_idle();
  }

  /// Runs one step and answers whether the replay compares after it.
  fn apply(&mut self, row: &Row) -> bool {
    match row.name() {
      | "init" | "ctorBecomeWith" => false,
      | "finishConstructWith" => {
        if self.actor.is_none() {
          let shared = Arc::clone(&self.shared);
          let props = Props::new(move || {
            shared.incarnation.fetch_add(1, Ordering::SeqCst);
            Swapper(Arc::clone(&shared))
          });
          self.actor = Some(self.system.actor_of(props));
          self.system.run_until_idle();
        }
        true
      },
      | "beginReceiveWith" => {
        self.turn = Some(Vec::new());
        false
      },
      | "becomeInReceiveWith" | "unbecomeInReceiveWith" => {
        self.turn.as_mut().expect("a turn has begun").push(row.call());
        false
      },
      | "finishReceive" => {
        self.send(End::Return);
        true
      },
      | "failAndRestartWith" => {
        self.send(End::Panic(RESTART));
        true
      },
      | "failAndResume" => {
        self.send(End::Panic(RESUME));
        true
      },
      | "stopActor" => {
        let actor = self.actor().clone();
        self.system.stop(&actor);
        self.system.run_until_idle();
        true
      },
      | other => panic!("unexpected step `{other}`"),
    }
  }

  fn observe(&self) -> Observed {
    Observed {
      stopped: self.actor.as_ref().is_some_and(|actor| self.system.is_actor_terminated(actor)),
      incarnation: self.shared.incarnation.load(Ordering::SeqCst),
      last_dispatched: self.shared.dispatched.lock().unwrap().last().map_or(-1, |number| i64::from(*number)),
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

/// The first step at which the actor differs from the run: its index, its
/// action, what the run expects, and what the actor shows.
type Departure = (usize, String, Observed, Observed);

fn replay(rows: &[Row]) -> Result<(), Departure> {
  let shared = Arc::new(Shared { incarnation: AtomicI64::new(-1), ..Shared::default() });
  *shared.constructions.lock().unwrap() = constructions(rows);
  let mut world = World::new(Arc::clone(&shared));
  let compare = |index: usize, row: &Row, world: &World| {
    let observed = world.observe();
    if observed == row.expected() {
      Ok(())
    } else {
      Err((index, row.action.clone(), row.expected(), observed))
    }
  };
  for (index, row) in rows.iter().enumerate() {
    if world.apply(row) {
      compare(index, row, &world)?;
    }
  }
  // A run that ends inside a turn has dispatched the turn's message.
  if world.turn.is_some() {
    world.send(End::Return);
    let last = rows.len() - 1;
    compare(last, &rows[last], &world)?;
  }
  Ok(())
}

/// The runs of a fixture; a mutant keeps only the runs it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  become_in_constructor_test: Option<Vec<Row>>,
  become_multiple_times_in_constructor_test: Option<Vec<Row>>,
  become_with_stacking_in_constructor_test: Option<Vec<Row>>,
  become_with_stacking_multiple_times_in_constructor_test: Option<Vec<Row>>,
  hotswap_with_become_test: Option<Vec<Row>>,
  revert_with_unbecome_test: Option<Vec<Row>>,
  revert_to_initial_on_restart_test: Option<Vec<Row>>,
  clear_stacked_behavior_on_restart_test: Option<Vec<Row>>,
  multi_op_within_single_receive_test: Option<Vec<Row>>,
  replace_keeps_lower_frames_test: Option<Vec<Row>>,
  resume_preserves_stack_test: Option<Vec<Row>>,
  all_actions_reachable_test: Option<Vec<Row>>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(json).expect("decode the hot swap traces");
  [
    ("becomeInConstructorTest", runs.become_in_constructor_test),
    ("becomeMultipleTimesInConstructorTest", runs.become_multiple_times_in_constructor_test),
    ("becomeWithStackingInConstructorTest", runs.become_with_stacking_in_constructor_test),
    ("becomeWithStackingMultipleTimesInConstructorTest", runs.become_with_stacking_multiple_times_in_constructor_test),
    ("hotswapWithBecomeTest", runs.hotswap_with_become_test),
    ("revertWithUnbecomeTest", runs.revert_with_unbecome_test),
    ("revertToInitialOnRestartTest", runs.revert_to_initial_on_restart_test),
    ("clearStackedBehaviorOnRestartTest", runs.clear_stacked_behavior_on_restart_test),
    ("multiOpWithinSingleReceiveTest", runs.multi_op_within_single_receive_test),
    ("replaceKeepsLowerFramesTest", runs.replace_keeps_lower_frames_test),
    ("resumePreservesStackTest", runs.resume_preserves_stack_test),
    ("allActionsReachableTest", runs.all_actions_reachable_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

#[test]
fn hot_swap_replays_the_runs() {
  let runs = runs(include_str!("hot_swap_traces.json"));
  assert_eq!(runs.len(), 12, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay(&rows) {
      panic!("{run}: {departure:?}");
    }
  }
}

#[test]
fn hot_swap_rejects_each_mutant() {
  for (mutant, json) in [
    ("discard_drops_all", include_str!("hot_swap_discard_drops_all_traces.json")),
    ("push_replaces_top", include_str!("hot_swap_push_replaces_top_traces.json")),
    ("ctor_always_pushes_init", include_str!("hot_swap_ctor_always_pushes_init_traces.json")),
    ("restart_keeps_stack", include_str!("hot_swap_restart_keeps_stack_traces.json")),
    ("dispatch_uses_init", include_str!("hot_swap_dispatch_uses_init_traces.json")),
    ("resume_resets_stack", include_str!("hot_swap_resume_resets_stack_traces.json")),
  ] {
    let runs = runs(json);
    assert!(!runs.is_empty(), "{mutant}: the fixture holds runs of the mutant");
    for (run, rows) in runs {
      // Each mutant departs in the behaviour that handles a message; the
      // restarts and the stop follow the run.
      match replay(&rows) {
        | Err((_, _, expected, observed))
          if expected.last_dispatched != observed.last_dispatched
            && (expected.incarnation, expected.stopped) == (observed.incarnation, observed.stopped) => {},
        | Err(departure) => panic!("{mutant} {run}: departs elsewhere: {departure:?}"),
        | Ok(()) => panic!("{mutant} {run}: the actor follows the mutant"),
      }
    }
  }
}
