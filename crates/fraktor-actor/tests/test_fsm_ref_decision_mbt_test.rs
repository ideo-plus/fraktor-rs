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

//! Replays `specs/test_fsm_ref.qnt` (module `test_fsm_ref_decision`)
//! against a real `TestFsmRef` through `quint-connect`.
//!
//! The model says what Pekko's `TestFSMRef` observes while a failed
//! machine's parent decides, and while the decision's stop or restart
//! waits for the machine's one child: the decision count, the instance the
//! test reads, whether the child has stopped, and how a call ended. The
//! driver performs each model action on the real machine and reads the
//! same values back:
//!
//! - `init`: the fixture of `WaitingDecision` up to the failure, with the
//!   parent's directive and the child's dispatcher picked by the model;
//! - `decide`: the parent's turn, then the machine's turn on the decision,
//!   each up to a step boundary, so the child's own stop is not run;
//! - `childStops`: the rest of the system's work;
//! - `setStateStep`, `startTimer`, `cancelTimer`: the `TestFsmRef` calls.
//!
//! The helper below follows `run_mbt` in `kernel::tests`, which an
//! integration test cannot reach.

use core::time::Duration;
use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor::kernel::actor::{Actor, ActorContext, Fsm, FsmState, FsmView, Props};
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::supervision::{Directive, SupervisorStrategy};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_fsm_ref::TestFsmRef;
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

const SPEC_SYSTEM_NAME: &str = "TestFSMRefDecisionMbt";

/// Long enough that no timer fires while a trace runs.
const NEVER: Duration = Duration::from_secs(600);

fn resolve_seed(default_seed: &str) -> String {
  match std::env::var("QUINT_SEED") {
    | Ok(value) if !value.is_empty() => value,
    | _ => default_seed.to_string(),
  }
}

fn run_mbt<D: Driver>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  default_seed: &str,
  max_samples: usize,
  max_steps: usize,
  driver: D,
) {
  let config = Config {
    test_name: test_name.to_string(),
    gen_config: RunConfig {
      spec: spec.to_string(),
      main: main.map(str::to_string),
      init: None,
      step: None,
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: resolve_seed(default_seed),
    },
  };
  if let Err(err) = run_test(driver, config) {
    panic!("{err}");
  }
}

fn pick<T: DeserializeOwned>(step: &Step, name: &str) -> Result<T> {
  let pick =
    step.nondet_picks.get(name).ok_or_else(|| std::io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(pick.clone())?)
}

#[derive(Clone, Debug, PartialEq)]
struct Data {
  generation: usize,
  label: &'static str,
}

/// The machine of `test_fsm_ref_held_decision_test`: state 1 moves to 2 on
/// `"advance"`, and state 2 fails on `"fail-in-state"`.
fn failing_fsm(generation: usize) -> Fsm<u8, Data> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, Data { generation, label: "initial" });
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, data: &Data| {
    if event.downcast_ref::<&str>() == Some(&"advance") {
      return Some(FsmState::goto(2).using(Data { generation: data.generation, label: "advanced" }));
    }
    Some(FsmState::stay())
  });
  fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &Data| {
    if event.downcast_ref::<&str>() == Some(&"fail-in-state") {
      panic!("held decision in the state function");
    }
    Some(FsmState::stay())
  });
  fsm
}

fn idle_fsm() -> Fsm<u8, ()> {
  let mut fsm = Fsm::new();
  fsm.start_with(0, ());
  fsm.when(0, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &()| {
    Some(FsmState::stay())
  });
  fsm
}

struct DecidingParent {
  decisions: Arc<AtomicUsize>,
  directive: Directive,
}

impl Actor for DecidingParent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let (decisions, directive) = (self.decisions.clone(), self.directive);
    SupervisorStrategy::one_for_one(10)
      .with_decider(move |_, _| {
        decisions.fetch_add(1, Ordering::Relaxed);
        directive
      })
      .with_logging_enabled(false)
  }
}

/// Takes no message: the plain child, and the actor whose message marks a
/// step.
struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

struct World {
  spec: FraktorSpec,
  decisions: Arc<AtomicUsize>,
  generations: Arc<AtomicUsize>,
  step_boundary: ActorRef,
  child: ActorRef,
  _calling_thread_child: Option<TestFsmRef<u8, ()>>,
  fsm: TestFsmRef<u8, Data>,
}

impl World {
  fn new(directive: Directive, calling_thread_child: bool) -> Self {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let decisions = Arc::new(AtomicUsize::new(0));
    let parent_decisions = decisions.clone();
    let parent =
      spec.system_mut().actor_of(Props::new(move || DecidingParent { decisions: parent_decisions.clone(), directive }));
    let step_boundary = spec.system_mut().actor_of(Props::new(|| Idle));
    spec.system_mut().run_until_idle();
    let generations = Arc::new(AtomicUsize::new(0));
    let machine_generations = generations.clone();
    let factory = move || failing_fsm(machine_generations.fetch_add(1, Ordering::Relaxed) + 1);
    let fsm = TestFsmRef::with_supervisor(spec.system_mut(), factory, &parent);
    let (child, calling_thread_child) = if calling_thread_child {
      let child = TestFsmRef::with_supervisor(spec.system_mut(), idle_fsm, &fsm.actor_ref());
      (child.actor_ref(), Some(child))
    } else {
      let strategy = SupervisorStrategy::one_for_one(10).with_logging_enabled(false);
      (spec.system().downgrade().spawn_child(&fsm.actor_ref(), Props::new(|| Idle), Some("child"), strategy), None)
    };
    spec.system_mut().run_until_idle();
    let dead_letters = spec.system().dead_letters();
    fsm.tell("advance", dead_letters.clone());
    spec.system_mut().run_until_idle();
    fsm.start_single_timer("named", Message::new("tick"), NEVER);
    fsm.tell("fail-in-state", dead_letters);
    assert!(spec.system_mut().run_one(), "the machine handles its failing message");
    Self { spec, decisions, generations, step_boundary, child, _calling_thread_child: calling_thread_child, fsm }
  }

  /// Runs the system turns queued so far and stops at the idle actor's
  /// message, so the child's own stop is not run.
  fn step(&mut self) {
    self.step_boundary.tell((), self.spec.system().dead_letters());
    assert!(self.spec.system_mut().run_one(), "the idle actor takes the step message");
  }

  /// Makes a `TestFsmRef` call and names how it ended, as the model does.
  fn call(&self, call: impl FnOnce(&TestFsmRef<u8, Data>)) -> String {
    match panic::catch_unwind(AssertUnwindSafe(|| call(&self.fsm))) {
      | Ok(()) => String::from("applied"),
      | Err(error) => {
        let message = panic_message(&error);
        if message.contains("underlying actor is terminated") {
          String::from("terminated")
        } else {
          format!("failed: {message}")
        }
      },
    }
  }

  fn observed(&self) -> Observed {
    let read = panic::catch_unwind(AssertUnwindSafe(|| Observed {
      readable: true,
      state: i64::from(self.fsm.state_name()),
      data_gen: self.fsm.state_data().generation as i64,
      named: self.fsm.is_timer_active("named"),
      other: self.fsm.is_timer_active("other"),
    }));
    read.unwrap_or(Observed { readable: false, state: 0, data_gen: 0, named: false, other: false })
  }
}

fn panic_message(payload: &Box<dyn Any + Send>) -> String {
  if let Some(text) = payload.downcast_ref::<String>() {
    return text.clone();
  }
  if let Some(text) = payload.downcast_ref::<&'static str>() {
    return (*text).to_string();
  }
  String::from("non-string panic")
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Observed {
  readable: bool,
  state: i64,
  #[serde(rename = "dataGen")]
  data_gen: i64,
  named: bool,
  other: bool,
}

/// The part of the model's machine the test can observe.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct MachineView {
  generation: i64,
  #[serde(rename = "childStopped")]
  child_stopped: bool,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct DecisionState {
  decisions: i64,
  machine: MachineView,
  observed: Observed,
  #[serde(rename = "lastCall")]
  last_call: String,
}

impl State<DecisionDriver> for DecisionState {
  fn from_driver(driver: &DecisionDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| std::io::Error::other("no world before init"))?;
    Ok(Self {
      decisions: world.decisions.load(Ordering::Relaxed) as i64,
      machine: MachineView {
        generation: world.generations.load(Ordering::Relaxed) as i64,
        child_stopped: world.spec.system().is_actor_terminated(&world.child),
      },
      observed: world.observed(),
      last_call: driver.last_call.clone(),
    })
  }
}

#[derive(Default)]
struct DecisionDriver {
  world: Option<World>,
  last_call: String,
}

impl DecisionDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| std::io::Error::other("no world before init").into())
  }
}

impl Driver for DecisionDriver {
  type State = DecisionState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => {
        let directive = match pick::<String>(step, "d")?.as_str() {
          | "resume" => Directive::Resume,
          | "restart" => Directive::Restart,
          | "stop" => Directive::Stop,
          | other => return Err(std::io::Error::other(format!("unknown directive `{other}`")).into()),
        };
        let calling_thread_child = pick::<String>(step, "k")? == "callingThread";
        if let Some(mut previous) = self.world.take() {
          previous.spec.terminate();
        }
        self.world = Some(World::new(directive, calling_thread_child));
        self.last_call = String::from("none");
      },
      | "decide" => {
        let world = self.world()?;
        world.step();
        world.step();
        self.last_call = String::from("none");
      },
      | "childStops" => {
        self.world()?.spec.system_mut().run_until_idle();
        self.last_call = String::from("none");
      },
      | "setStateStep" => {
        let target = u8::try_from(pick::<i64>(step, "target")?).map_err(std::io::Error::other)?;
        let outcome = self.world()?.call(|fsm| fsm.set_state(Some(target), None, None));
        self.last_call = outcome;
      },
      | "startTimer" => {
        let outcome = self.world()?.call(|fsm| fsm.start_single_timer("other", Message::new("tick"), NEVER));
        self.last_call = outcome;
      },
      | "cancelTimer" => {
        let outcome = self.world()?.call(|fsm| fsm.cancel_timer("named"));
        self.last_call = outcome;
      },
      | other => {
        return Err(std::io::Error::other(format!("unexpected test_fsm_ref_decision action `{other}`")).into());
      },
    }
    Ok(())
  }
}

/// Seed 0x1756 with 3 samples of at most 6 steps gives the three traces
/// kept as the fixed inputs (a resume, a restart and a stop, each with a
/// child on another dispatcher). `QUINT_SEED` replaces the seed.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn test_fsm_ref_decision_mbt() {
  run_mbt(
    "test_fsm_ref_decision_mbt",
    "specs/test_fsm_ref.qnt",
    Some("test_fsm_ref_decision"),
    "0x1756",
    3,
    6,
    DecisionDriver::default(),
  );
}
