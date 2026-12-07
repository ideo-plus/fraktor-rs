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

//! Model-based tests that replay `specs/fsm_construction.qnt` traces against
//! the constructor of a real [`Fsm`] actor via `quint-connect` (#1209,
//! #1426).
//!
//! While the model builds, the driver records the constructor's steps as a
//! recipe. `start` creates the actor from a factory that replays the
//! recipe: the initial state is 1, or a state with no state function when
//! the recipe initializes into a missing one; `register` adds a
//! termination handler that records its version; timers run for a minute,
//! so they never fire within a trace, and `startLong` starts one over the
//! scheduler's limit. The actor wraps the machine and calls its
//! `initialize` from its own `pre_start` for `initMissingInPreStart`.
//! `message` sends it a subscription, a message every state takes, and
//! `stop` stops it.
//!
//! The compared state: the phase, the handler calls, and the timers the
//! actor registered with the executor, read from its test handle, which
//! mirrors only what reached the executor, also after the actor stopped or
//! failed to start.

use alloc::collections::BTreeSet;
use alloc::string::String;
use alloc::{format, vec::Vec};
use core::time::Duration;

use spin::Mutex;

use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::kernel::actor::test_support::FsmHandle;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Fsm;
use crate::kernel::actor::FsmState;
use crate::kernel::actor::FsmStopReason;
use crate::kernel::actor::FsmView;
use crate::kernel::actor::Props;
use crate::kernel::actor::SubscribeTransitionCallBack;
use crate::kernel::actor::FSM_TIMER_MAX_DELAY;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::{assert_rejects_mutants, run_mbt, TraceMutant};

const SPEC: &str = "../../crates/fraktor-actor/specs/fsm_construction.qnt";
const TEST_NAME: &str = "fsm_construction_matches_quint_spec";
const SEED: &str = "0x1209";
const MAX_SAMPLES: usize = 200;
const MAX_STEPS: usize = 12;

const BUILDING: i64 = 0;
const RUNNING: i64 = 1;
const STOPPED: i64 = 2;
const FAILED: i64 = 3;
const NORMAL: i64 = 1;
const SHUTDOWN: i64 = 2;
const FAILURE: i64 = 3;
/// A state with no state function.
const NOWHERE: i32 = 9;
const TIMER_NAMES: [&str; 2] = ["T", "U"];

type Calls = Arc<Mutex<Vec<(i64, i64)>>>;

/// One step of the constructor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ctor {
  StartT,
  StartU,
  CancelT,
  Register,
  InitPresent,
  InitMissing,
  StartLong,
  InitMissingInPreStart,
}

fn reason_code(reason: &FsmStopReason) -> i64 {
  match reason {
    | FsmStopReason::Normal => NORMAL,
    | FsmStopReason::Shutdown => SHUTDOWN,
    | FsmStopReason::Failure(_) => FAILURE,
  }
}

/// The constructor the recipe describes.
fn machine(recipe: &[Ctor], calls: &Calls, handle: FsmHandle<i32, i32>) -> Fsm<i32, i32> {
  let mut fsm = Fsm::new();
  let missing = recipe.contains(&Ctor::InitMissing) || recipe.contains(&Ctor::InitMissingInPreStart);
  let initial = if missing { NOWHERE } else { 1 };
  fsm.start_with(initial, 0);
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _data: &i32| {
    Some(FsmState::stay())
  });
  let mut version = 0;
  for build in recipe {
    match build {
      | Ctor::StartT => fsm.start_single_timer("T", Message::new("T"), Duration::from_secs(60)),
      | Ctor::StartU => fsm.start_single_timer("U", Message::new("U"), Duration::from_secs(60)),
      | Ctor::CancelT => fsm.cancel_timer("T"),
      | Ctor::Register => {
        version += 1;
        let (calls, version) = (calls.clone(), version);
        fsm.on_termination(move |_context, reason, _state, _data| {
          calls.lock().push((version, reason_code(reason)));
        });
      },
      | Ctor::InitPresent | Ctor::InitMissing => fsm.initialize(),
      | Ctor::StartLong => {
        fsm.start_single_timer("L", Message::new("L"), FSM_TIMER_MAX_DELAY + Duration::from_millis(10));
      },
      | Ctor::InitMissingInPreStart => {},
    }
  }
  fsm.attach_handle(handle);
  fsm
}

/// The actor that runs the machine, calling its `initialize` from its own
/// `pre_start` when the recipe leaves it there.
struct Wrapper {
  fsm: Fsm<i32, i32>,
  initialize_in_pre_start: bool,
}

impl Actor for Wrapper {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    self.fsm.pre_start(context);
    if self.initialize_in_pre_start {
      self.fsm.initialize();
    }
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    self.fsm.receive(context, message);
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) {
    self.fsm.post_stop_with_context(context);
  }
}

/// The system the actor runs in, once it has started.
struct Running {
  system: ActorSystem,
  fsm: ActorRef,
  handle: FsmHandle<i32, i32>,
}

#[derive(Default)]
struct World {
  recipe: Vec<Ctor>,
  running: Option<Running>,
  stopped: bool,
  calls: Calls,
}

impl World {
  fn start(&mut self) {
    let mut system = ActorSystem::new("FsmConstructionMbt", Arc::new(ChannelBoundary::new()));
    let handle = FsmHandle::new();
    let (recipe, calls, machine_handle) = (self.recipe.clone(), self.calls.clone(), handle.clone());
    let initialize_in_pre_start = recipe.contains(&Ctor::InitMissingInPreStart);
    let fsm = system.actor_of(Props::new(move || Wrapper {
      fsm: machine(&recipe, &calls, machine_handle.clone()),
      initialize_in_pre_start,
    }));
    system.run_until_idle();
    self.running = Some(Running { system, fsm, handle });
  }

  fn stop(&mut self) {
    if let Some(running) = self.running.as_mut() {
      let fsm = running.fsm.clone();
      running.system.stop(&fsm);
      running.system.run_until_idle();
    }
    self.stopped = true;
  }

  fn message(&mut self) {
    if let Some(running) = self.running.as_mut() {
      let subscriber = running.system.dead_letters();
      running.fsm.tell(SubscribeTransitionCallBack(subscriber), running.system.dead_letters());
      running.system.run_until_idle();
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    if let Some(running) = self.running.as_mut() {
      drop(running.system.terminate());
      running.system.run_until_idle();
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
  Init,
  Build(Ctor),
  Start,
  Message,
  Stop,
}

impl Action {
  fn of(step: &Step) -> Result<Self> {
    Ok(match step.action_taken.as_str() {
      | "init" => Self::Init,
      | "startT" => Self::Build(Ctor::StartT),
      | "startU" => Self::Build(Ctor::StartU),
      | "cancelT" => Self::Build(Ctor::CancelT),
      | "register" => Self::Build(Ctor::Register),
      | "initPresent" => Self::Build(Ctor::InitPresent),
      | "initMissing" => Self::Build(Ctor::InitMissing),
      | "startLong" => Self::Build(Ctor::StartLong),
      | "initMissingInPreStart" => Self::Build(Ctor::InitMissingInPreStart),
      | "start" => Self::Start,
      | "message" => Self::Message,
      | "stop" => Self::Stop,
      | action => return Err(std::io::Error::other(format!("unexpected action `{action}`")).into()),
    })
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct FsmConstructionState {
  phase: i64,
  registered: BTreeSet<String>,
  calls: Vec<(i64, i64)>,
}

#[derive(Default)]
struct FsmConstructionDriver {
  world: World,
}

impl FsmConstructionDriver {
  fn apply(&mut self, action: Action) {
    match action {
      | Action::Init => self.world = World::default(),
      | Action::Build(build) => self.world.recipe.push(build),
      | Action::Start => self.world.start(),
      | Action::Message => self.world.message(),
      | Action::Stop => self.world.stop(),
    }
  }

  fn observe(&self) -> FsmConstructionState {
    let world = &self.world;
    let (phase, registered) = match &world.running {
      | None => (BUILDING, BTreeSet::new()),
      | Some(running) => {
        let phase = if world.stopped {
          STOPPED
        } else if running.system.is_actor_terminated(&running.fsm) {
          FAILED
        } else {
          RUNNING
        };
        // The handle keeps the records of what reached the executor after
        // the actor stopped or failed to start.
        let names =
          TIMER_NAMES.iter().filter(|name| running.handle.is_timer_active(name)).map(|name| String::from(*name));
        (phase, names.collect())
      },
    };
    FsmConstructionState { phase, registered, calls: world.calls.lock().clone() }
  }
}

impl State<FsmConstructionDriver> for FsmConstructionState {
  fn from_driver(driver: &FsmConstructionDriver) -> Result<Self> {
    Ok(driver.observe())
  }
}

impl Driver for FsmConstructionDriver {
  type State = FsmConstructionState;

  fn step(&mut self, step: &Step) -> Result {
    self.apply(Action::of(step)?);
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_construction_matches_quint_spec() {
  run_mbt(TEST_NAME, SPEC, None, SEED, MAX_SAMPLES, MAX_STEPS, FsmConstructionDriver::default());
}

/// Runs `actions` from a fresh world and returns what the driver observed.
fn observe_after(actions: &[Action]) -> FsmConstructionState {
  let mut driver = FsmConstructionDriver::default();
  for action in actions {
    driver.apply(*action);
  }
  driver.observe()
}

// The input of the model's `lateHandlerIsNotCalledTest` and of its negative
// control `bugLateHandlerTest`.
#[test]
fn a_handler_registered_after_a_failed_initialize_is_never_called() {
  use Action::*;
  let observed = observe_after(&[Build(Ctor::InitMissing), Build(Ctor::Register), Start, Stop]);
  assert!(observed.calls.is_empty(), "{observed:?}");
}

// The input of the model's `earlyHandlerHearsTheFailureTest`.
#[test]
fn the_handler_held_at_initialize_hears_the_failure_once() {
  use Action::*;
  let observed = observe_after(&[Build(Ctor::Register), Build(Ctor::InitMissing), Build(Ctor::Register), Start, Stop]);
  assert_eq!(observed.calls, [(1, FAILURE)]);
}

// The input of the model's `timersWithoutInitializeTest` and of its negative
// control `bugNeedsInitializeTest`.
#[test]
fn a_constructor_timer_reaches_the_executor_without_initialize() {
  use Action::*;
  let observed = observe_after(&[Build(Ctor::StartT), Start]);
  assert_eq!(observed.registered, BTreeSet::from([String::from("T")]));
}

// The input of the model's `timersAfterAFailedInitializeStandTest` and of its
// negative control `bugKeepsTimersTest`.
#[test]
fn a_failed_initialize_ends_only_the_timers_started_before_it() {
  use Action::*;
  let observed = observe_after(&[Build(Ctor::StartT), Build(Ctor::InitMissing), Build(Ctor::StartU), Start]);
  assert_eq!(observed.registered, BTreeSet::from([String::from("U")]));
}

// The input of the model's `stopAfterAFailedInitializeKeepsLaterTimersTest`
// and of its negative control `bugStopEndsLaterTimersTest`.
#[test]
fn a_stop_after_a_failed_initialize_keeps_the_later_timers() {
  use Action::*;
  let observed = observe_after(&[Build(Ctor::InitMissing), Build(Ctor::StartU), Start, Stop]);
  assert_eq!(observed.phase, STOPPED);
  assert_eq!(observed.registered, BTreeSet::from([String::from("U")]));
}

// The input of the model's `longStartKeepsEarlierTimersTest` and of its
// negative control `bugLongDropsEarlierTest`.
#[test]
fn a_rejected_start_keeps_the_timers_started_before_it() {
  use Action::*;
  let observed = observe_after(&[Build(Ctor::StartT), Build(Ctor::StartLong), Start]);
  assert_eq!(observed.phase, FAILED);
  assert_eq!(observed.registered, BTreeSet::from([String::from("T")]));
  assert!(observed.calls.is_empty());
}

// The input of the model's `failedInitializeBeforeLongStartIsHeardTest`.
#[test]
fn a_failed_initialize_before_a_rejected_start_is_heard() {
  use Action::*;
  let observed = observe_after(&[
    Build(Ctor::Register),
    Build(Ctor::InitMissing),
    Build(Ctor::StartU),
    Build(Ctor::StartLong),
    Start,
  ]);
  assert_eq!(observed.phase, FAILED);
  assert_eq!(observed.registered, BTreeSet::from([String::from("U")]));
  assert_eq!(observed.calls, [(1, FAILURE)]);
}

// The input of the model's `initializeInPreStartIsReportedTest` and of its
// negative control `bugLateInitializeUnreportedTest`.
#[test]
fn initialize_in_pre_start_is_reported_at_the_next_message() {
  use Action::*;
  let started = observe_after(&[Build(Ctor::Register), Build(Ctor::StartT), Build(Ctor::InitMissingInPreStart), Start]);
  assert_eq!(started.registered, BTreeSet::from([String::from("T")]));
  assert!(started.calls.is_empty());
  let observed =
    observe_after(&[Build(Ctor::Register), Build(Ctor::StartT), Build(Ctor::InitMissingInPreStart), Start, Message]);
  assert!(observed.registered.is_empty());
  assert_eq!(observed.calls, [(1, FAILURE)]);
}

type Mutant = TraceMutant<'static, FsmConstructionState>;

// Negative controls: each mutant puts the behaviour before #1209 and #1426
// in place of the action it breaks, and the real machine rejects its traces.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_construction_rejects_each_mutant() {
  assert_rejects_mutants(
    TEST_NAME,
    SPEC,
    None,
    (SEED, MAX_SAMPLES, MAX_STEPS),
    &[
      Mutant {
        name: "late-handler-hears-the-failure",
        from: "action start = all {",
        to: "action start = startBugLateHandler\n  action startFixed = all {",
        differs: |model, rust| model.calls != rust.calls,
      },
      Mutant {
        name: "timers-need-initialize",
        from: "action start = all {",
        to: "action start = startBugNeedsInitialize\n  action startFixed = all {",
        differs: |model, rust| model.registered != rust.registered,
      },
      Mutant {
        name: "failed-initialize-keeps-timers",
        from: "action initMissing = all {",
        to: "action initMissing = initMissingBugKeepsTimers\n  action initMissingFixed = all {",
        differs: |model, rust| model.registered != rust.registered,
      },
      Mutant {
        name: "rejected-start-drops-earlier-timers",
        from: "action start = all {",
        to: "action start = startBugLongDropsEarlier\n  action startFixed = all {",
        differs: |model, rust| model.registered != rust.registered,
      },
      Mutant {
        name: "stop-after-failed-initialize-ends-later-timers",
        from: "action stop = all {",
        to: "action stop = stopBugEndsLaterTimers\n  action stopFixed = all {",
        differs: |model, rust| model.registered != rust.registered,
      },
      Mutant {
        name: "initialize-in-pre-start-unreported",
        from: "action message = all {",
        to: "action message = messageBugLateInitializeUnreported\n  action messageFixed = all {",
        differs: |model, rust| model.calls != rust.calls,
      },
    ],
    FsmConstructionDriver::default,
  );
}
