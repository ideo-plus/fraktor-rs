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

// Replays `specs/fsm_timing.qnt` traces from the fixed fixture
// `fsm_timing_traces.json` (written by scripts/fsm_timing_traces.py, which
// also says which traces it selects and why) on a real `Fsm` behind a
// `TestFsmRef`, on a system with a 10 ms scheduler tick and a clock the test
// moves.
//
// The machine has the model's states: 0 without a state timeout, 1 and 2
// with the default timeout DEFAULT_MS, and no state function for 9. Every
// event it handles (an ordinary message, a named timer's message, a
// `StateTimeout`) makes the transition the trace picked for that step, which
// the test leaves in a shared cell before the step.
//
// Before each step the clock moves to the step's reading. The steps:
// - `ordinary`: the message goes to the mailbox and the system runs.
// - `start:*`, `cancel:*`: `TestFsmRef` starts (with the planned delay) or
//   cancels the named timer on the machine, outside its receive.
// - `acceptNamed`, `acceptState`: the reading is the planned deadline of the
//   timer whose mark the model accepts, so running the system fires the timer
//   and the machine handles its mark.
// - `namedDue`, `stateDue`, `drop*`: nothing. The generator fires a timer late,
//   at the step that accepts its mark; a mark the model drops came from a
//   timer the machine has already cancelled, replaced, or left behind.
// - `restart`: a message whose handling panics; the guardian restarts the
//   machine. `stop`: `ActorSystem::stop`. `stopFromState`: an ordinary
//   message the machine handles with `FsmState::stop()`.
//
// After each step the test compares whether the machine is alive and, while
// it is, its state, whether its state timer is active, and the names of its
// active named timers.
//
// The negative control replays traces of six mutants of the spec
// (scripts/quint_fsm_timing_cases.py: M01, M02, M03 select the state timer
// wrongly, M09 keeps a cancelled timer, M14 keeps an accepted single timer,
// M22 keeps the named timers over a restart), which the machine must reject.
// M33 and M34 replay the named runs for a recorded reason and `stop()`.

use core::time::Duration;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};

use fraktor_actor::adaptor::{ChannelBoundary, UnwindCatcher};
use fraktor_actor::kernel::actor::{ActorContext, Fsm, FsmState, FsmTimeout, FsmView, SchedulerSettings, StateTimeout};
use fraktor_actor::kernel::actor_system::ActorSystem;
use fraktor_actor::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::setup::ActorSystemSetup;
use fraktor_actor::kernel::Clock;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit::test_fsm_ref::TestFsmRef;
use serde::Deserialize;

const TICK: Duration = Duration::from_millis(10);
/// The default state timeout of states 1 and 2 (`DEFAULT_MS` of the generator).
const DEFAULT_MS: u64 = 1_000_000_000;
const NAMES: [&str; 2] = ["a", "b"];
/// How long one replay may take before the test reports where it stopped.
const REPLAY_LIMIT: Duration = Duration::from_secs(60);

#[derive(Deserialize)]
struct Fixture {
  traces: Vec<Vec<Step>>,
  m01: Vec<Vec<Step>>,
  m02: Vec<Vec<Step>>,
  m03: Vec<Vec<Step>>,
  m09: Vec<Vec<Step>>,
  m14: Vec<Vec<Step>>,
  m22: Vec<Vec<Step>>,
  recorded_reason: Vec<Step>,
  stop_from_state: Vec<Step>,
  m33: Vec<Step>,
  m34: Vec<Step>,
}

#[derive(Deserialize)]
struct Step {
  step: String,
  picks: Picks,
  time: u64,
  delay: u64,
  compare: Compare,
}

/// The picks of a step; a step that uses none of them carries "", 0, or false.
#[derive(Deserialize)]
struct Picks {
  kind: String,
  target: u8,
  ov: String,
  name: String,
  repeat: bool,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Compare {
  alive: bool,
  state: u8,
  #[serde(rename = "stActive")]
  st_active: bool,
  timers: Vec<String>,
}

fn fixture() -> Fixture {
  itf::from_str(include_str!("fsm_timing_traces.json")).expect("decode the fsm timing traces")
}

#[derive(Clone)]
struct ControlledClock(Arc<AtomicU64>);

impl ControlledClock {
  fn move_to(&self, ms: u64) -> Result<(), String> {
    let target = Duration::from_millis(ms).as_nanos() as u64;
    let now = self.0.load(Ordering::SeqCst);
    if target < now {
      return Err(format!("the plan moves the clock back to {ms} ms"));
    }
    self.0.store(target, Ordering::SeqCst);
    Ok(())
  }
}

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// The transition the machine makes for the event of the current step.
#[derive(Clone, Copy)]
struct Instruction {
  kind: Kind,
  target: u8,
  timeout: Option<FsmTimeout>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
  Goto,
  Stay,
  Unhandled,
}

type Cell = Arc<Mutex<Option<Instruction>>>;

#[derive(Clone, Copy)]
struct Ordinary;
#[derive(Clone, Copy)]
struct Crash;
#[derive(Clone, Copy)]
struct NamedTimerMessage;
#[derive(Clone, Copy)]
struct StopFromState;

fn transition(cell: &Cell, message: &Message) -> Option<FsmState<u8, ()>> {
  if message.is::<Crash>() {
    panic!("the replay restarts the machine");
  }
  if message.is::<StopFromState>() {
    return Some(FsmState::stop());
  }
  if !(message.is::<Ordinary>() || message.is::<NamedTimerMessage>() || message.is::<StateTimeout>()) {
    return None;
  }
  let instruction = cell.lock().unwrap().expect("the step leaves an instruction before the machine runs");
  let state = match instruction.kind {
    | Kind::Goto => FsmState::goto(instruction.target),
    | Kind::Stay => FsmState::stay(),
    | Kind::Unhandled => return None,
  };
  Some(match instruction.timeout {
    | Some(timeout) => state.for_max(timeout),
    | None => state,
  })
}

fn machine(cell: Cell) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new();
  fsm.start_with(0, ());
  for (state, timeout) in
    [(0_u8, None), (1, Some(Duration::from_millis(DEFAULT_MS))), (2, Some(Duration::from_millis(DEFAULT_MS)))]
  {
    let cell = Arc::clone(&cell);
    fsm.when_with_state_timeout(
      state,
      timeout,
      move |_: &mut ActorContext<'_>, _: &FsmView<u8>, message: &Message, _: &()| transition(&cell, message),
    );
  }
  fsm.initialize();
  fsm
}

struct World {
  system: ActorSystem,
  clock: ControlledClock,
  cell: Cell,
  fsm: TestFsmRef<u8, ()>,
}

impl World {
  fn new() -> Self {
    // A `TestFsmRef` runs its machine on the calling-thread dispatcher, which
    // a `FraktorSpec` system defines; this system defines it the same way.
    let calling_thread =
      DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
    let setup =
      ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK)).and(Dispatchers::new(vec![calling_thread]));
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "FsmTimingMbt",
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    fraktor_actor::adaptor::attach_wait_driver(&system);
    let clock = ControlledClock(Arc::new(AtomicU64::new(0)));
    system.set_clock(Arc::new(clock.clone()));
    let cell: Cell = Arc::new(Mutex::new(None));
    let for_machine = Arc::clone(&cell);
    let fsm = TestFsmRef::new(&mut system, move || machine(Arc::clone(&for_machine)));
    system.run_until_idle();
    Self { system, clock, cell, fsm }
  }

  fn instruct(&self, step: &Step) -> Result<(), String> {
    let picks = &step.picks;
    let kind = match picks.kind.as_str() {
      | "Goto" => Kind::Goto,
      | "Stay" => Kind::Stay,
      | "Unhandled" => Kind::Unhandled,
      | other => return Err(format!("unexpected kind {other:?}")),
    };
    let timeout = match picks.ov.as_str() {
      | "NoOverride" => None,
      | "OverrideAfter" => Some(FsmTimeout::After(Duration::from_millis(step.delay))),
      | "OverrideInfinite" => Some(FsmTimeout::Infinite),
      | other => return Err(format!("unexpected override {other:?}")),
    };
    *self.cell.lock().unwrap() = Some(Instruction { kind, target: picks.target, timeout });
    Ok(())
  }

  fn name(step: &Step) -> Result<&str, String> {
    let name = step.picks.name.as_str();
    NAMES.iter().copied().find(|known| *known == name).ok_or_else(|| format!("unexpected timer name {name}"))
  }

  fn apply(&mut self, step: &Step) -> Result<(), String> {
    self.clock.move_to(step.time)?;
    match step.step.as_str() {
      | "init" | "namedDue" | "stateDue" => {},
      | last if last.starts_with("drop") => {},
      | "ordinary" => {
        self.instruct(step)?;
        self.fsm.tell(Ordinary, self.system.dead_letters());
        self.system.run_until_idle();
      },
      | "acceptNamed" | "acceptState" => {
        self.instruct(step)?;
        self.system.run_until_idle();
      },
      | "start:new" | "start:replace" => {
        let name = Self::name(step)?;
        let delay = Duration::from_millis(step.delay);
        let message = Message::new(NamedTimerMessage);
        if step.picks.repeat {
          self.fsm.start_timer_with_fixed_delay(name, message, delay);
        } else {
          self.fsm.start_single_timer(name, message, delay);
        }
      },
      | "cancel:present" | "cancel:absent" => self.fsm.cancel_timer(Self::name(step)?),
      | "restart" => {
        self.fsm.tell(Crash, self.system.dead_letters());
        self.system.run_until_idle();
      },
      | "stop" => {
        self.system.stop(&self.fsm.actor_ref());
        self.system.run_until_idle();
      },
      | "stopFromState" => {
        self.fsm.tell(StopFromState, self.system.dead_letters());
        self.system.run_until_idle();
      },
      | other => return Err(format!("unexpected step `{other}`")),
    }
    Ok(())
  }

  fn observe(&self, model: &Compare) -> Compare {
    if self.system.is_actor_terminated(&self.fsm.actor_ref()) {
      // A stopped machine cannot be read; only `alive` is compared.
      return Compare { alive: false, state: model.state, st_active: model.st_active, timers: model.timers.clone() };
    }
    Compare {
      alive: true,
      state: self.fsm.state_name(),
      st_active: self.fsm.is_state_timer_active(),
      timers: NAMES.iter().filter(|name| self.fsm.is_timer_active(name)).map(|name| name.to_string()).collect(),
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

/// How far a replay has gone, for the report of one that does not answer.
type Progress = Arc<Mutex<String>>;

#[derive(Debug)]
struct Difference {
  index: usize,
  action: String,
  observed: Compare,
  expected: Compare,
}

fn replay(trace: Vec<Step>, progress: &Progress) -> Result<(), Difference> {
  let mut world = World::new();
  for (index, step) in trace.into_iter().enumerate() {
    *progress.lock().unwrap() = format!("step {index} ({}) at {} ms", step.step, step.time);
    world.apply(&step).unwrap_or_else(|error| panic!("step {index} ({}): {error}", step.step));
    let observed = world.observe(&step.compare);
    if observed != step.compare {
      return Err(Difference { index, action: step.step, observed, expected: step.compare });
    }
  }
  Ok(())
}

/// Replays `trace` on a thread of its own, and fails with the step it had
/// reached when it does not answer within REPLAY_LIMIT.
fn replay_within_limit(label: &str, trace: Vec<Step>) -> Result<(), Difference> {
  assert!(!trace.is_empty(), "{label}: the fixture holds steps");
  let progress: Progress = Arc::new(Mutex::new(String::from("before the first step")));
  let (answer, answered) = mpsc::channel();
  let reached = Arc::clone(&progress);
  std::thread::spawn(move || {
    let _ = answer.send(replay(trace, &reached));
  });
  match answered.recv_timeout(REPLAY_LIMIT) {
    | Ok(result) => result,
    | Err(error) => panic!("{label}: {error}, last at {}", progress.lock().unwrap()),
  }
}

#[test]
fn fsm_timing_replays_the_selected_traces() {
  let fixture = fixture();
  assert!(!fixture.traces.is_empty(), "the fixture holds traces");
  for (index, trace) in fixture.traces.into_iter().enumerate() {
    if let Err(departure) = replay_within_limit(&format!("trace {index}"), trace) {
      panic!("trace {index}: {departure:?}");
    }
  }
}

#[test]
fn fsm_timing_rejects_each_mutant() {
  let fixture = fixture();
  for (ident, traces) in [
    ("M01", fixture.m01),
    ("M02", fixture.m02),
    ("M03", fixture.m03),
    ("M09", fixture.m09),
    ("M14", fixture.m14),
    ("M22", fixture.m22),
  ] {
    assert!(!traces.is_empty(), "{ident}: the fixture holds traces of the mutant");
    for (index, trace) in traces.into_iter().enumerate() {
      let label = format!("{ident} trace {index}");
      assert!(replay_within_limit(&label, trace).is_err(), "{label}: the machine follows the mutant");
    }
  }
}

#[test]
fn fsm_timing_replays_stop_reason_keeps_timer() {
  replay_within_limit("recordedReasonKeepsTimerUntilItFiresTest", fixture().recorded_reason).unwrap();
}

#[test]
fn fsm_timing_replays_stop_reason_from_state() {
  replay_within_limit("fsmStateStopRecordsNormalTest", fixture().stop_from_state).unwrap();
}

#[test]
fn fsm_timing_rejects_stop_reason_mutants() {
  let fixture = fixture();
  let m33 = replay_within_limit("M33", fixture.m33).expect_err("M33: terminate cleared the timer again");
  assert_eq!((m33.index, m33.action.as_str()), (3, "ordinary"));
  assert_eq!(m33.observed.timers, ["a"]);
  assert!(m33.expected.timers.is_empty());

  let m34 = replay_within_limit("M34", fixture.m34).expect_err("M34: stop() silently stayed in the state");
  assert_eq!((m34.index, m34.action.as_str()), (3, "stopFromState"));
  assert!(!m34.observed.alive);
  assert!(m34.expected.alive);
}
