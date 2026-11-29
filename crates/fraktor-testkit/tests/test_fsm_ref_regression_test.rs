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

//! Behaviour contracts of `TestFsmRef` that the ported spec does not
//! cover: a named timer must not invalidate an armed state timer, the
//! user guardian must be acceptable as an explicit supervisor, and a
//! machine that fails to start must not hand out a reference.
//!
//! The cases after them follow Pekko's `TestFSMRef` where the port
//! differed (docs/design/issue-198-fsm-timing-actor-ref.md, sections 11.4,
//! 11.5 and 11.8). Once the machine has stopped, every accessor that goes
//! through `underlyingActor` throws `underlying actor is terminated`
//! (`TestActorRef.scala:126`) (#361). A timer or state timeout over the
//! longest delay Pekko's scheduler takes throws in the calling test, after
//! the machine has taken the call: `setState` has made the transition and
//! `startTimer` has cancelled the old timer of the same name (#362).
//! The accessors read whether the machine has stopped without a lock, as
//! `isTerminated` reads the mailbox, so they also panic after
//! `system.terminate()`, and an actor's `receive` or another thread can call
//! them while the system runs an actor (#361).
//!
//! The cases at the end follow Pekko's `setState` for the state timer, which
//! calls `applyState` and so cancels no earlier state timer (#370) and arms
//! the default of the state it enters when no timeout is given (#375)
//! (docs/design/issue-370-375-set-state-timer.md, sections 2 to 4).

use core::time::Duration;

use std::panic::catch_unwind;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::adaptor::UnwindCatcher;
use fraktor_actor::kernel::actor::{Actor, ActorContext, DeadLetter, Fsm, FsmState, FsmView, Props, StateTimeout};
use fraktor_actor::kernel::actor_path::ActorPath;
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::actor_system::ActorSystem;
use fraktor_actor::kernel::event::EventClass;
use fraktor_actor::kernel::message::{Envelope, Message};
use fraktor_actor::kernel::Clock;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_fsm_ref::TestFsmRef;

const SPEC_SYSTEM_NAME: &str = "TestFSMRefRegression";

/// How long a case waits for the machine to process what it was sent.
const SETTLE_MAX: Duration = Duration::from_secs(3);

/// Waits until the machine has processed everything sent to it so far.
fn settle<S, D>(spec: &mut FraktorSpec, fsm: &TestFsmRef<S, D>)
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Clone + Send + 'static,
{
  let sentinel = fsm.send_sentinel();
  spec.await_cond(|| fsm.processed_sequence() >= sentinel, SETTLE_MAX);
}

fn guardian(spec: &FraktorSpec) -> ActorRef {
  let path =
    ActorPath::from_string(&format!("pekko://{SPEC_SYSTEM_NAME}")).expect("the root path parses").with_child("user");
  spec.system().resolve_actor_ref(&path)
}

fn timer_fsm() -> Fsm<i32, ()> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, ());
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _data: &()| {
    Some(FsmState::stay())
  });
  fsm
}

fn timeout_fsm() -> Fsm<i32, String> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, String::new());
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, _data: &String| {
    if event.is::<StateTimeout>() {
      return Some(FsmState::goto(2).using("timeout".to_string()));
    }
    Some(FsmState::stay())
  });
  fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _data: &String| {
    Some(FsmState::stay())
  });
  fsm
}

fn failing_fsm() -> Fsm<i32, ()> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, ());
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _data: &()| {
    Some(FsmState::stay())
  });
  fsm.on_transition(|_context: &mut ActorContext<'_>, _from: &i32, _to: &i32| {
    panic!("the initial transition fails");
  });
  fsm.initialize();
  fsm
}

#[test]
fn state_timeout_still_fires_after_a_named_timer_starts() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm =
    TestFsmRef::with_name(spec.system_mut(), timeout_fsm, "regression-state-timeout").expect("the name is free");
  fsm.set_state(None, None, Some(Duration::from_millis(150)));
  settle(&mut spec, &fsm);
  assert!(fsm.is_state_timer_active(), "the state timer is not armed");
  fsm.start_single_timer("named", Message::new("tick"), Duration::from_secs(60));
  settle(&mut spec, &fsm);
  assert!(fsm.is_state_timer_active(), "starting a named timer disarmed the state timer");
  spec.await_cond(|| fsm.state_name() == 2, SETTLE_MAX);
  assert_eq!(fsm.state_data(), "timeout");
  spec.terminate();
}

#[test]
fn creation_with_the_user_guardian_as_supervisor() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let guardian = guardian(&spec);
  let fsm = TestFsmRef::with_supervisor(spec.system_mut(), timer_fsm, &guardian);
  settle(&mut spec, &fsm);
  assert_eq!(fsm.state_name(), 1);
  assert_eq!(fsm.supervisor(), guardian);
  assert_eq!(fsm.actor_ref().path().parent(), guardian.path());
  spec.terminate();
}

#[test]
fn creation_fails_when_the_machine_fails_to_start() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
    let _reference = TestFsmRef::with_name(spec.system_mut(), failing_fsm, "regression-failing-start");
  }));
  assert!(outcome.is_err(), "a machine that fails to start handed out a reference");
  spec.terminate();
}

// ---------------------------------------------------------------------------
// A machine on a manual clock, driven by `run_until_idle`.
// ---------------------------------------------------------------------------

const CLOCK_SYSTEM_NAME: &str = "TestFSMRefRegressionClock";

/// The text every accessor panics with once the machine has stopped.
const TERMINATED: &str = "underlying actor is terminated";

/// `FSM_TIMER_MAX_DELAY`, the longest delay Pekko's scheduler takes at its
/// default tick of 10 ms (10 ms × `i32::MAX`). Written out so that the
/// cases of #361 in this file build before the constant exists; the
/// constant itself is pinned in `fraktor-actor`'s
/// `fsm_timer_max_delay_test.rs`.
const LIMIT: Duration = Duration::from_millis(21_474_836_470);

/// One nanosecond over the limit.
const OVER: Duration = Duration::from_nanos(21_474_836_470_000_001);

/// `Long.MaxValue` nanoseconds, Pekko's `SomeMaxFiniteDuration`.
const I64_MAX_NANOS: Duration = Duration::from_nanos(i64::MAX as u64);

/// The state with no state function.
const NOWHERE: u8 = 9;

// #388: Pekko's message has no prefix. The port puts one in front of it.
fn too_far(prefix: &str) -> String {
  format!(
    "{prefix}: Task scheduled with [21474836] seconds delay, which is too far in future, maximum delay is [21474835] \
     seconds"
  )
}

fn panic_text(payload: Box<dyn std::any::Any + Send>) -> String {
  if let Some(text) = payload.downcast_ref::<String>() {
    return text.clone();
  }
  payload.downcast_ref::<&str>().map(|text| (*text).to_string()).unwrap_or_else(|| "<non-string panic>".to_string())
}

#[derive(Clone)]
struct ManualClock(Arc<Mutex<Duration>>);

impl ManualClock {
  fn new() -> Self {
    Self(Arc::new(Mutex::new(Duration::from_secs(1))))
  }

  fn advance(&self, by: Duration) {
    *self.0.lock().unwrap() += by;
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

type Log = Arc<Mutex<Vec<String>>>;

// States 1 and 2 have a state function, `NOWHERE` has none. State 1
// panics on `fail` and stays on everything else. Every `&str` state 1
// receives is recorded as `recv <text>`, which is how a timer's message
// arrives, and every reported transition as `T <from>-><to>`;
// `initialize()` reports `1->1` once per instance.
fn clock_machine(log: Log) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, 0);
  let received = log.clone();
  fsm.when(1, move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
    if let Some(text) = event.downcast_ref::<&'static str>() {
      received.lock().unwrap().push(format!("recv {text}"));
      if *text == "fail" {
        panic!("the state function fails");
      }
    }
    Some(FsmState::stay())
  });
  fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
    Some(FsmState::stay())
  });
  fsm.on_transition(move |_context: &mut ActorContext<'_>, from: &u8, to: &u8| {
    log.lock().unwrap().push(format!("T {from}->{to}"));
  });
  fsm.initialize();
  fsm
}

struct ClockWorld {
  system: ActorSystem,
  clock: ManualClock,
  log: Log,
  fsm: TestFsmRef<u8, u32>,
}

impl ClockWorld {
  /// A system with `UnwindCatcher`, so a failing state function restarts
  /// the machine, on a manual clock.
  fn new() -> Self {
    Self::with_machine(clock_machine)
  }

  /// The same system, running the machine `build` makes.
  fn with_machine(build: impl Fn(Log) -> Fsm<u8, u32> + Send + Sync + 'static) -> Self {
    let mut system =
      ActorSystem::with_failure_catcher(CLOCK_SYSTEM_NAME, Arc::new(ChannelBoundary::new()), Arc::new(UnwindCatcher));
    let clock = ManualClock::new();
    system.set_clock(Arc::new(clock.clone()));
    let log: Log = Log::default();
    let machine_log = log.clone();
    let fsm = TestFsmRef::new(&mut system, move || build(machine_log.clone()));
    system.run_until_idle();
    Self { system, clock, log, fsm }
  }

  fn settle(&mut self) {
    self.system.run_until_idle();
  }

  fn transitions(&self) -> Vec<String> {
    self.log.lock().unwrap().iter().filter(|line| line.starts_with("T ")).cloned().collect()
  }

  fn received(&self, text: &str) -> usize {
    let wanted = format!("recv {text}");
    self.log.lock().unwrap().iter().filter(|line| **line == wanted).count()
  }

  /// Runs `call` and returns the text it panicked with, or `None`.
  fn panic_of(&self, call: impl FnOnce(&TestFsmRef<u8, u32>)) -> Option<String> {
    catch_unwind(AssertUnwindSafe(|| call(&self.fsm))).err().map(panic_text)
  }
}

// ---------------------------------------------------------------------------
// #361: `TestFsmRef` after the machine has stopped.
// ---------------------------------------------------------------------------

// A: once the machine has stopped, every accessor that goes through
// Pekko's `underlyingActor` panics with `underlying actor is terminated`,
// the read of the state timer included.
#[test]
fn every_accessor_panics_once_the_machine_has_stopped() {
  let mut world = ClockWorld::new();
  world.fsm.set_state(None, None, Some(Duration::from_secs(60)));
  world.settle();
  assert!(world.fsm.is_state_timer_active(), "set_state did not arm the state timer");

  world.system.stop(&world.fsm.actor_ref());
  world.settle();
  assert!(world.system.is_actor_terminated(&world.fsm.actor_ref()), "the machine did not stop");

  let outcomes: Vec<(&str, Option<String>)> = vec![
    (
      "is_state_timer_active",
      world.panic_of(|fsm| {
        let _ = fsm.is_state_timer_active();
      }),
    ),
    (
      "state_name",
      world.panic_of(|fsm| {
        let _ = fsm.state_name();
      }),
    ),
    (
      "state_data",
      world.panic_of(|fsm| {
        let _ = fsm.state_data();
      }),
    ),
    (
      "is_timer_active",
      world.panic_of(|fsm| {
        let _ = fsm.is_timer_active("t");
      }),
    ),
    ("set_state", world.panic_of(|fsm| fsm.set_state(None, None, None))),
    (
      "start_single_timer",
      world.panic_of(|fsm| fsm.start_single_timer("t", Message::new("t"), Duration::from_secs(1))),
    ),
    (
      "start_timer_with_fixed_delay",
      world.panic_of(|fsm| fsm.start_timer_with_fixed_delay("t", Message::new("t"), Duration::from_secs(1))),
    ),
    (
      "start_timer_at_fixed_rate",
      world.panic_of(|fsm| fsm.start_timer_at_fixed_rate("t", Message::new("t"), Duration::from_secs(1))),
    ),
    ("cancel_timer", world.panic_of(|fsm| fsm.cancel_timer("t"))),
  ];
  let expected: Vec<(&str, Option<String>)> =
    outcomes.iter().map(|(accessor, _)| (*accessor, Some(TERMINATED.to_string()))).collect();
  assert_eq!(outcomes, expected);
}

// A': the same after `system.terminate()`, whose `stop_all` runs no
// termination callback: every accessor still panics, as Pekko's
// `isTerminated` reads the closed mailbox (`dungeon/Dispatch.scala:71`).
#[test]
fn every_accessor_panics_once_the_system_has_terminated() {
  let mut world = ClockWorld::new();
  world.fsm.start_single_timer("t", Message::new("t"), Duration::from_secs(60));
  world.settle();

  world.system.terminate();

  let outcomes: Vec<(&str, Option<String>)> = vec![
    (
      "is_state_timer_active",
      world.panic_of(|fsm| {
        let _ = fsm.is_state_timer_active();
      }),
    ),
    (
      "state_name",
      world.panic_of(|fsm| {
        let _ = fsm.state_name();
      }),
    ),
    (
      "state_data",
      world.panic_of(|fsm| {
        let _ = fsm.state_data();
      }),
    ),
    (
      "is_timer_active",
      world.panic_of(|fsm| {
        let _ = fsm.is_timer_active("t");
      }),
    ),
    ("set_state", world.panic_of(|fsm| fsm.set_state(None, None, None))),
    (
      "start_single_timer",
      world.panic_of(|fsm| fsm.start_single_timer("t", Message::new("t"), Duration::from_secs(1))),
    ),
    (
      "start_timer_with_fixed_delay",
      world.panic_of(|fsm| fsm.start_timer_with_fixed_delay("t", Message::new("t"), Duration::from_secs(1))),
    ),
    (
      "start_timer_at_fixed_rate",
      world.panic_of(|fsm| fsm.start_timer_at_fixed_rate("t", Message::new("t"), Duration::from_secs(1))),
    ),
    ("cancel_timer", world.panic_of(|fsm| fsm.cancel_timer("t"))),
  ];
  let expected: Vec<(&str, Option<String>)> =
    outcomes.iter().map(|(accessor, _)| (*accessor, Some(TERMINATED.to_string()))).collect();
  assert_eq!(outcomes, expected);
}

// B: an ordinary message cancels the state timer, so the slot reads false
// before any stop.
#[test]
fn an_ordinary_message_clears_the_state_timer_before_the_stop() {
  let mut world = ClockWorld::new();
  world.fsm.set_state(None, None, Some(Duration::from_secs(60)));
  world.settle();
  assert!(world.fsm.is_state_timer_active(), "set_state did not arm the state timer");

  world.fsm.tell("ping", world.system.dead_letters());
  world.settle();
  assert!(!world.fsm.is_state_timer_active());
}

// C: a restarted machine is a new instance whose state timer starts
// cleared, and reading it does not panic, as the machine has not stopped.
#[test]
fn a_restarted_machine_reads_its_state_timer_as_inactive() {
  let mut world = ClockWorld::new();
  world.fsm.set_state(None, None, Some(Duration::from_secs(60)));
  world.settle();
  assert!(world.fsm.is_state_timer_active(), "set_state did not arm the state timer");

  // `set_state` is a reported transition, so `1->1` is already reported
  // twice; the restarted instance's `initialize()` reports it once more.
  assert_eq!(world.transitions(), ["T 1->1", "T 1->1"]);

  world.fsm.tell("fail", world.system.dead_letters());
  world.settle();
  assert_eq!(world.transitions(), ["T 1->1", "T 1->1", "T 1->1"], "the machine did not restart");
  assert!(!world.fsm.is_state_timer_active());
}

// ---------------------------------------------------------------------------
// #362: `TestFsmRef` with a delay over the limit.
// ---------------------------------------------------------------------------

// s1: `set_state` over the limit panics in the calling test after the
// machine has made the transition: the state and data are the ones given,
// the transition is reported, no state timer is armed, and the machine
// does not restart.
#[test]
fn set_state_over_the_limit_panics_in_the_caller_after_the_transition() {
  let mut world = ClockWorld::new();
  let panic = world.panic_of(|fsm| fsm.set_state(Some(2), Some(7), Some(OVER)));
  assert_eq!(panic, Some(too_far("FSM state timeout")));

  world.settle();
  assert_eq!(world.fsm.state_name(), 2);
  assert_eq!(world.fsm.state_data(), 7);
  assert!(!world.fsm.is_state_timer_active());
  assert_eq!(world.transitions(), ["T 1->1", "T 1->2"]);
}

// s2: into a state with no state function, Pekko's `makeTransition` goes
// to `terminate` and never arms the timeout, so nothing panics.
#[test]
fn set_state_over_the_limit_into_a_missing_state_does_not_panic() {
  let mut world = ClockWorld::new();
  assert_eq!(world.panic_of(|fsm| fsm.set_state(Some(NOWHERE), None, Some(OVER))), None);

  world.settle();
  assert_eq!(world.fsm.state_name(), 1);
  assert_eq!(world.fsm.state_data(), 0);
  assert_eq!(world.transitions(), ["T 1->1"]);
}

// s3: `Long.MaxValue` nanoseconds is Pekko's `SomeMaxFiniteDuration`,
// which arms nothing and does not panic.
#[test]
fn set_state_with_i64_max_nanoseconds_arms_nothing() {
  let mut world = ClockWorld::new();
  assert_eq!(world.panic_of(|fsm| fsm.set_state(None, None, Some(I64_MAX_NANOS))), None);

  world.settle();
  assert!(!world.fsm.is_state_timer_active(), "set_state armed a state timer for i64::MAX nanoseconds");
}

// s4: exactly the limit is taken and armed.
#[test]
fn set_state_with_exactly_the_limit_arms_the_state_timer() {
  let mut world = ClockWorld::new();
  assert_eq!(world.panic_of(|fsm| fsm.set_state(None, None, Some(LIMIT))), None);

  world.settle();
  assert!(world.fsm.is_state_timer_active());
}

// s5: starting the same name over the limit panics in the calling test
// after the machine has cancelled the old timer, whose entry stays in the
// table, as in Pekko's `startTimer`: the name still reads as active, and
// neither the old nor the new message fires.
#[test]
fn restarting_a_timer_over_the_limit_cancels_the_old_one_and_panics_in_the_caller() {
  let mut world = ClockWorld::new();
  world.fsm.start_single_timer("x", Message::new("tick-x"), Duration::from_secs(1));
  world.settle();

  let panic = world.panic_of(|fsm| fsm.start_single_timer("x", Message::new("tick-x2"), OVER));
  assert_eq!(panic, Some(too_far("FSM timer x")));

  world.settle();
  assert!(world.fsm.is_timer_active("x"), "the entry of x left the table");
  world.clock.advance(Duration::from_secs(1));
  world.settle();
  assert_eq!(world.received("tick-x"), 0, "the old timer of x fired");
  assert_eq!(world.received("tick-x2"), 0, "the new timer of x fired");
  assert_eq!(world.transitions(), ["T 1->1"], "the machine restarted");
}

// ---------------------------------------------------------------------------
// #361: reading a running machine from elsewhere.
// ---------------------------------------------------------------------------

/// Reads whether "x" is active, as `ok <value>`, or as `panic <text>` when
/// the read panics.
fn read_timer(fsm: &TestFsmRef<i32, ()>) -> String {
  match catch_unwind(AssertUnwindSafe(|| fsm.is_timer_active("x"))) {
    | Ok(active) => format!("ok {active}"),
    | Err(payload) => format!("panic {}", panic_text(payload)),
  }
}

/// An actor that reads the machine each time it receives a message, from
/// its own `receive` or from a thread it starts and joins there, and
/// records what it read.
struct Reader {
  fsm: Arc<TestFsmRef<i32, ()>>,
  log: Log,
  from_another_thread: bool,
}

impl Actor for Reader {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {
    let read = if self.from_another_thread {
      let fsm = self.fsm.clone();
      std::thread::spawn(move || read_timer(&fsm)).join().expect("the reading thread ends")
    } else {
      read_timer(&self.fsm)
    };
    self.log.lock().unwrap().push(read);
  }
}

/// Starts a machine and a `Reader` of it, sends the reader one message,
/// and returns what it read.
fn read_while_the_system_runs_an_actor(from_another_thread: bool) -> Vec<String> {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = Arc::new(TestFsmRef::new(spec.system_mut(), timer_fsm));
  settle(&mut spec, &fsm);
  let log: Log = Log::default();
  let (reader_fsm, reader_log) = (fsm.clone(), log.clone());
  let reader = spec.system_mut().actor_of(Props::new(move || Reader {
    fsm: reader_fsm.clone(),
    log: reader_log.clone(),
    from_another_thread,
  }));
  reader.tell("read", spec.system().dead_letters());
  spec.system_mut().run_until_idle();
  let reads = log.lock().unwrap().clone();
  spec.terminate();
  reads
}

// r3: an actor reads the machine from its `receive`. Pekko's accessors
// read `isTerminated`, the mailbox's closed flag, without a lock, so the
// read does not panic.
#[test]
fn an_actor_reads_the_machine_from_its_receive() {
  assert_eq!(read_while_the_system_runs_an_actor(false), ["ok false"]);
}

// r4: the same from another thread while the system runs the actor.
#[test]
fn another_thread_reads_the_machine_while_the_system_runs_an_actor() {
  assert_eq!(read_while_the_system_runs_an_actor(true), ["ok false"]);
}

// K2 (control): a function reference reads the machine from its call.
#[test]
fn a_function_reference_reads_the_machine() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = Arc::new(TestFsmRef::new(spec.system_mut(), timer_fsm));
  settle(&mut spec, &fsm);
  let log: Log = Log::default();
  let (reader_fsm, reader_log) = (fsm.clone(), log.clone());
  let reader = spec.system_mut().function_ref("reader", move |_: &ActorRef, _message: Message| {
    reader_log.lock().unwrap().push(read_timer(&reader_fsm));
  });
  reader.tell("read", spec.system().dead_letters());
  spec.system_mut().run_until_idle();
  assert_eq!(*log.lock().unwrap(), ["ok false"]);
  spec.terminate();
}

// TestFSMRef.scala:71 and FSM.scala:886-912: setState transitions before scheduling.
// The `FSM state timeout: ` prefix expected of the panic over the limit is the
// port's own (#388).
fn caller_panic(call: impl FnOnce()) -> String {
  panic_text(catch_unwind(AssertUnwindSafe(call)).expect_err("expected a panic on the calling thread"))
}

#[test]
fn timeout_limit_uses_state_from_the_preceding_set_state() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = TestFsmRef::new(spec.system_mut(), || {
    let mut machine = Fsm::new();
    machine.start_with(NOWHERE, ());
    machine.when(1, |_, _, _, _| Some(FsmState::stay()));
    machine
  });
  fsm.set_state(Some(1), None, None);
  assert_eq!(caller_panic(|| fsm.set_state(None, None, Some(OVER))), too_far("FSM state timeout"));
  assert_eq!(fsm.state_name(), 1);
  assert!(!fsm.is_state_timer_active());
}

// FSM.scala:895-899: the handler runs before the new state is installed.
#[test]
fn a_failed_transition_can_be_retried_on_the_same_instance() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let starts = Arc::new(AtomicU64::new(0));
  let count = starts.clone();
  let fsm = TestFsmRef::new(spec.system_mut(), move || {
    count.fetch_add(1, Ordering::SeqCst);
    let mut machine = timeout_fsm();
    machine.on_transition(|_, from, to| {
      if (*from, *to) == (1, 2) {
        panic!("transition failed");
      }
    });
    machine
  });
  for _ in 0..2 {
    assert_eq!(caller_panic(|| fsm.set_state(Some(2), None, None)), "transition failed");
    assert_eq!(fsm.state_name(), 1);
  }
  assert_eq!(starts.load(Ordering::SeqCst), 1);
}

// TestActorRef.scala:58-60,124-126: a previous receive can stop the underlying actor.
#[test]
fn set_state_after_a_self_stop_reports_termination() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = TestFsmRef::new(spec.system_mut(), || {
    let mut machine = Fsm::new();
    machine.start_with(1, ());
    machine.when(1, |ctx, _, event, _| {
      if event.downcast_ref::<&str>() == Some(&"die") {
        ctx.stop(&ctx.self_ref());
      }
      Some(FsmState::stay())
    });
    machine.when(2, |_, _, _, _| Some(FsmState::stay()));
    machine
  });
  fsm.tell("die", spec.system().dead_letters());
  assert_eq!(caller_panic(|| fsm.set_state(Some(2), None, None)), TERMINATED);
}

type TimerDeliveries = Arc<Mutex<Vec<ActorRef>>>;

// FSM.scala:141-149,596-605,625,895-899: the reservation happens inside the
// handler, even if it throws. The timer delivers its payload with deadLetters as
// sender, as `Timer.schedule` calls `scheduleOnce` without one.
fn transition_timer(deliveries: TimerDeliveries, fail: bool) -> Fsm<u8, ()> {
  let mut machine = Fsm::new();
  machine.start_with(1, ());
  for state in [1, 2] {
    let deliveries = deliveries.clone();
    machine.when(state, move |ctx, _, event, _| {
      if event.downcast_ref::<&str>() == Some(&"tick") {
        deliveries.lock().unwrap().push(ctx.sender());
      }
      Some(FsmState::stay())
    });
  }
  machine.on_transition_with_view(move |_, view, from, to| {
    if (*from, *to) == (1, 2) {
      view.start_single_timer("s", Message::new("tick"), Duration::from_secs(60));
      if fail {
        panic!("boom after timer");
      }
    }
  });
  machine
}

fn check_transition_timer(fail: bool, settle_before_read: bool) {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let system = spec.system_mut();
  let clock = ManualClock::new();
  system.set_clock(Arc::new(clock.clone()));
  let deliveries = TimerDeliveries::default();
  let log = deliveries.clone();
  let fsm = TestFsmRef::new(system, move || transition_timer(log.clone(), fail));
  let transition = || fsm.set_state(Some(2), None, None);
  if fail {
    assert_eq!(caller_panic(transition), "boom after timer");
  } else {
    transition();
  }
  if settle_before_read {
    settle(&mut spec, &fsm);
  }
  assert_eq!(fsm.state_name(), if fail { 1 } else { 2 });
  assert!(fsm.is_timer_active("s"));
  assert!(deliveries.lock().unwrap().is_empty());
  for _ in 0..2 {
    clock.advance(Duration::from_secs(60));
    spec.system_mut().run_until_idle();
    assert_eq!(*deliveries.lock().unwrap(), [spec.system().dead_letters()]);
  }
}

#[test]
fn transition_timer_is_active_on_return() {
  check_transition_timer(false, false);
}

#[test]
fn transition_timer_fires_without_another_event_after_settling() {
  check_transition_timer(false, true);
}

#[test]
fn failed_transition_preserves_its_single_timer() {
  check_transition_timer(true, false);
}

// #392: the executor is already borrowed throughout receive. Joining inside
// receive keeps that borrow live until the call on the other thread finishes.
struct StateWriter {
  target: Arc<TestFsmRef<i32, ()>>,
  concurrent: bool,
  observed: Log,
}

impl Actor for StateWriter {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {
    let write = || catch_unwind(AssertUnwindSafe(|| self.target.set_state(Some(1), None, None))).err().map(panic_text);
    let result = if self.concurrent { std::thread::scope(|scope| scope.spawn(write).join().unwrap()) } else { write() };
    self.observed.lock().unwrap().extend(result);
  }
}

fn check_writer_during_receive(concurrent: bool) {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let target = Arc::new(TestFsmRef::new(spec.system_mut(), timer_fsm));
  let observed = Log::default();
  let log = observed.clone();
  let actor = spec.system_mut().actor_of(Props::new(move || StateWriter {
    target: target.clone(),
    concurrent,
    observed: log.clone(),
  }));
  actor.tell("write", spec.system().dead_letters());
  spec.system_mut().run_until_idle();
  assert_eq!(*observed.lock().unwrap(), ["already borrowed: re-entrant or concurrent use"]);
}

#[test]
fn set_state_during_receive_reports_reentry() {
  check_writer_during_receive(false);
}

#[test]
fn set_state_while_another_thread_runs_receive_reports_contention() {
  check_writer_during_receive(true);
}

// The default ShardBoundary clock returns None. Pekko has no clockless system.
// The expectations on it come from docs/design/issue-181-testfsmref.md, section
// 10.4 (item 2) and section 10.7 (item 10).
struct Clockless(ChannelBoundary);

impl fraktor_actor::kernel::executor::ShardBoundary for Clockless {
  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }
  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }
  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }
  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }
  fn close(&self) {
    self.0.close();
  }
}

fn check_clockless_transition(fail: bool, expected: &str, state: u8) {
  let mut system = ActorSystem::with_failure_catcher(
    SPEC_SYSTEM_NAME,
    Arc::new(Clockless(ChannelBoundary::new())),
    Arc::new(UnwindCatcher),
  );
  let fsm = TestFsmRef::new(&mut system, move || transition_timer(TimerDeliveries::default(), fail));
  // Neither a timer registration failure nor a handler panic may leave
  // an excessive timeout for the next successful call.
  for timeout in [None, Some(OVER)] {
    assert_eq!(caller_panic(|| fsm.set_state(Some(2), None, timeout)), expected);
    assert_eq!(fsm.state_name(), state);
    fsm.set_state(Some(1), None, None);
    assert_eq!(fsm.state_name(), 1);
  }
}

#[test]
fn clockless_timer_reports_the_missing_clock_after_transition() {
  check_clockless_transition(
    false,
    "FSM timer: a finite FSM timer needs a monotonic clock, but this system has none",
    2,
  );
}

#[test]
fn clockless_timer_preserves_the_transition_failure() {
  check_clockless_transition(true, "boom after timer", 1);
}

// Pekko has no clockless system, so the expectation comes from
// docs/design/issue-181-testfsmref.md, section 10.4 (item 2: the registration
// reports an error) and section 10.7 (item 10: the caller receives it). A timer
// that could not be registered never fires, so it must not read as active, on
// return or after a later `set_state`.
#[test]
fn clockless_timer_that_failed_to_register_is_not_active() {
  let mut system = ActorSystem::with_failure_catcher(
    SPEC_SYSTEM_NAME,
    Arc::new(Clockless(ChannelBoundary::new())),
    Arc::new(UnwindCatcher),
  );
  let fsm = TestFsmRef::new(&mut system, || transition_timer(TimerDeliveries::default(), false));
  assert_eq!(
    caller_panic(|| fsm.set_state(Some(2), None, None)),
    "FSM timer: a finite FSM timer needs a monotonic clock, but this system has none"
  );
  assert_eq!(fsm.state_name(), 2);
  assert!(!fsm.is_timer_active("s"), "the timer that failed to register reads as active on return");
  fsm.set_state(Some(1), None, None);
  assert_eq!(fsm.state_name(), 1);
  assert!(!fsm.is_timer_active("s"), "the timer that failed to register reads as active after a later set_state");
}

// TestFSMRefSpec.scala:38-43, "A TestFSMRef must allow access to state data".
#[test]
fn set_state_preserves_data_from_the_preceding_message() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = TestFsmRef::new(spec.system_mut(), || {
    let mut machine = Fsm::new();
    machine.start_with(1, "");
    machine.when(1, |_, _, event, _| match event.downcast_ref::<&str>() {
      | Some(&"go") => Some(FsmState::goto(2).using("go")),
      | _ => None,
    });
    machine.when(2, |_, _, _, _| Some(FsmState::stay()));
    machine
  });
  fsm.tell("go", spec.system().dead_letters());
  fsm.set_state(Some(1), None, None);
  assert_eq!(fsm.state_name(), 1);
  assert_eq!(fsm.state_data(), "go");
}

// ---------------------------------------------------------------------------
// #370, #375: the state timers `set_state` leaves and arms.
// ---------------------------------------------------------------------------

const fn millis(count: u64) -> Duration {
  Duration::from_millis(count)
}

// States 1 to 3 have a state function, `NOWHERE` has none, and state 2
// registers `default_of_2` as its state timeout. A state timeout is logged as
// `timeout <state>` and adds one to the data; state 2 then goes to 3, and
// states 1 and 3 stay. Every other event stays. Each instance logs `start`.
// The machine does not call `initialize()`, so it starts in 1 with no state
// timer.
fn deadline_machine(log: Log, default_of_2: Option<Duration>) -> Fsm<u8, u32> {
  log.lock().unwrap().push("start".to_string());
  let function = |state: u8, log: Log| {
    move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, data: &u32| {
      if !event.is::<StateTimeout>() {
        return Some(FsmState::stay());
      }
      log.lock().unwrap().push(format!("timeout {state}"));
      let next = if state == 2 { FsmState::goto(3) } else { FsmState::stay() };
      Some(next.using(data + 1))
    }
  };
  let mut fsm = Fsm::new();
  fsm.start_with(1, 0);
  fsm.when(1, function(1, log.clone()));
  fsm.when_with_state_timeout(2, default_of_2, function(2, log.clone()));
  fsm.when(3, function(3, log));
  fsm
}

impl ClockWorld {
  fn with_deadlines(default_of_2: Option<Duration>) -> Self {
    Self::with_machine(move |log| deadline_machine(log, default_of_2))
  }

  fn advance(&mut self, by: Duration) {
    self.clock.advance(by);
    self.settle();
  }

  /// The state timeouts the machine has taken, in order.
  fn timeouts(&self) -> Vec<String> {
    self.log.lock().unwrap().iter().filter(|line| line.starts_with("timeout ")).cloned().collect()
  }

  fn instances(&self) -> usize {
    self.log.lock().unwrap().iter().filter(|line| *line == "start").count()
  }

  /// The state name, the state data, and whether the state timer reads as
  /// active.
  fn observed(&self) -> (u8, u32, bool) {
    (self.fsm.state_name(), self.fsm.state_data(), self.fsm.is_state_timer_active())
  }
}

// #370: the state timer of the state `set_state` leaves stays armed, and its
// timeout reaches the state the machine is in when it fires.
#[test]
fn set_state_without_a_timeout_keeps_the_earlier_state_timer() {
  let mut world = ClockWorld::with_deadlines(None);
  world.fsm.set_state(Some(1), None, Some(millis(100)));
  world.fsm.set_state(Some(2), None, None);
  assert_eq!(world.observed(), (2, 0, true));

  world.advance(millis(99));
  assert_eq!(world.timeouts(), Vec::<String>::new());
  world.advance(millis(1));
  assert_eq!(world.timeouts(), ["timeout 2"]);
  assert_eq!(world.observed(), (3, 1, true));
  world.advance(millis(1_000));
  assert_eq!(world.timeouts(), ["timeout 2"]);
}

// #375, `FSM.scala:909-911`: without a timeout, `set_state` arms the default
// of the state it enters.
#[test]
fn set_state_without_a_timeout_arms_the_destination_default() {
  let mut world = ClockWorld::with_deadlines(Some(millis(100)));
  world.fsm.set_state(Some(2), None, None);
  assert_eq!(world.observed(), (2, 0, true));

  world.advance(millis(99));
  assert_eq!(world.timeouts(), Vec::<String>::new());
  world.advance(millis(1));
  assert_eq!(world.timeouts(), ["timeout 2"]);
  assert_eq!((world.fsm.state_name(), world.fsm.state_data()), (3, 1));
  world.advance(millis(1_000));
  assert_eq!(world.timeouts(), ["timeout 2"]);
}

// #375: a `set_state` that leaves out the name enters the current state, whose
// default it arms.
#[test]
fn set_state_without_a_name_or_a_timeout_arms_the_current_state_default() {
  let mut world = ClockWorld::with_deadlines(Some(millis(100)));
  world.fsm.set_state(Some(2), None, Some(Duration::from_secs(60)));
  world.fsm.set_state(None, Some(7), None);
  assert_eq!(world.observed(), (2, 7, true));

  world.advance(millis(99));
  assert_eq!(world.timeouts(), Vec::<String>::new());
  world.advance(millis(1));
  assert_eq!(world.timeouts(), ["timeout 2"]);
  assert_eq!((world.fsm.state_name(), world.fsm.state_data()), (3, 8));
}

// #370, #375: the destination's default is armed beside the earlier state
// timer, and each fires at its own deadline.
#[test]
fn the_destination_default_stands_beside_the_earlier_state_timer() {
  let mut world = ClockWorld::with_deadlines(Some(millis(200)));
  world.fsm.set_state(Some(1), None, Some(millis(50)));
  world.fsm.set_state(Some(2), None, None);
  assert_eq!(world.observed(), (2, 0, true));

  world.advance(millis(49));
  assert_eq!(world.timeouts(), Vec::<String>::new());
  world.advance(millis(1));
  assert_eq!(world.timeouts(), ["timeout 2"]);
  world.advance(millis(149));
  assert_eq!(world.timeouts(), ["timeout 2"]);
  world.advance(millis(1));
  assert_eq!(world.timeouts(), ["timeout 2", "timeout 3"]);
  assert_eq!((world.fsm.state_name(), world.fsm.state_data()), (3, 2));
}

// #370: two state timers of one generation both fire.
#[test]
fn the_state_timers_of_two_set_states_both_fire() {
  let mut world = ClockWorld::with_deadlines(None);
  world.fsm.set_state(Some(1), None, Some(millis(50)));
  world.fsm.set_state(Some(1), None, Some(millis(200)));
  assert_eq!(world.observed(), (1, 0, true));

  world.advance(millis(49));
  assert_eq!(world.timeouts(), Vec::<String>::new());
  world.advance(millis(1));
  assert_eq!(world.timeouts(), ["timeout 1"]);
  world.advance(millis(149));
  assert_eq!(world.timeouts(), ["timeout 1"]);
  world.advance(millis(1));
  assert_eq!(world.timeouts(), ["timeout 1", "timeout 1"]);
  assert_eq!(world.observed(), (1, 2, true));
  world.advance(millis(1_000));
  assert_eq!(world.timeouts(), ["timeout 1", "timeout 1"]);
}

// `FSM.scala:849-855`: a message received between the two deadlines cancels
// the latest state timer, so nothing arrives at its deadline.
#[test]
fn a_message_between_the_two_deadlines_cancels_the_latest_state_timer() {
  let mut world = ClockWorld::with_deadlines(None);
  world.fsm.set_state(Some(1), None, Some(millis(50)));
  world.fsm.set_state(Some(1), None, Some(millis(200)));
  world.advance(millis(50));
  assert_eq!(world.timeouts(), ["timeout 1"]);

  world.fsm.tell("ping", world.system.dead_letters());
  world.settle();
  assert_eq!(world.observed(), (1, 1, false));
  world.clock.advance(millis(150));
  assert!(!world.system.run_one(), "the latest state timer was not cancelled");
  assert_eq!(world.timeouts(), ["timeout 1"]);
}

// `FSM.scala:818-821` and `:849-855`: a message received before both deadlines
// cancels the latest state timer only. The earlier one still fires, and its
// mark is dropped by the generation.
#[test]
fn a_message_before_both_deadlines_cancels_the_latest_and_drops_the_earlier_mark() {
  let mut world = ClockWorld::with_deadlines(None);
  world.fsm.set_state(Some(1), None, Some(millis(50)));
  world.fsm.set_state(Some(1), None, Some(millis(200)));
  world.fsm.tell("ping", world.system.dead_letters());
  world.settle();
  assert_eq!(world.observed(), (1, 0, false));

  world.clock.advance(millis(50));
  assert!(world.system.run_one(), "the mark of the earlier state timer was not delivered");
  assert!(!world.system.run_one(), "more than the mark of the earlier state timer was delivered");
  assert_eq!(world.timeouts(), Vec::<String>::new());
  world.clock.advance(millis(150));
  assert!(!world.system.run_one(), "the latest state timer was not cancelled");
  assert_eq!(world.timeouts(), Vec::<String>::new());
  assert_eq!(world.observed(), (1, 0, false));
}

// `FSM.scala:924-940`, `Scheduler.scala:355-359`: a stop cancels the latest
// state timer only. The earlier one fires once at the stopped machine, and
// the dead letter has the machine as both its sender and its recipient.
#[test]
fn a_stop_leaves_the_earlier_state_timer_to_reach_dead_letters_from_the_machine() {
  let mut world = ClockWorld::with_deadlines(None);
  let letters: Arc<Mutex<Vec<(ActorRef, ActorRef)>>> = Arc::default();
  let sink = letters.clone();
  let collector = world.system.function_ref("collector", move |_: &ActorRef, message: Message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      sink.lock().unwrap().push((letter.sender().clone(), letter.recipient().clone()));
    }
  });
  world.system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>()).expect("subscribes");
  world.fsm.set_state(Some(1), None, Some(millis(50)));
  world.fsm.set_state(Some(1), None, Some(millis(200)));

  let machine = world.fsm.actor_ref();
  world.system.stop(&machine);
  world.settle();
  assert!(world.system.is_actor_terminated(&machine), "the machine did not stop");

  world.advance(millis(49));
  assert_eq!(*letters.lock().unwrap(), []);
  world.advance(millis(1));
  let expected = [(machine.clone(), machine)];
  assert_eq!(*letters.lock().unwrap(), expected);
  world.advance(millis(150));
  assert_eq!(*letters.lock().unwrap(), expected);
  world.advance(millis(1_000));
  assert_eq!(*letters.lock().unwrap(), expected);
}

#[test]
fn stop_cancels_the_previous_state_timer_after_deadline_overflow() {
  let mut world = ClockWorld::with_deadlines(None);
  let machine = world.fsm.actor_ref();
  let recipient = machine.clone();
  let count = Arc::new(AtomicU64::new(0));
  let deliveries = count.clone();
  let collector = world.system.function_ref("collector", move |_: &ActorRef, message: Message| {
    if message.downcast_ref::<DeadLetter>().is_some_and(|letter| letter.recipient() == &recipient) {
      deliveries.fetch_add(1, Ordering::SeqCst);
    }
  });
  world.system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>()).expect("subscribes");

  world.advance(Duration::MAX - Duration::from_secs(1) - world.clock.monotonic());
  world.fsm.set_state(Some(1), None, Some(millis(100)));
  world.fsm.set_state(Some(1), None, Some(Duration::from_secs(2)));
  world.system.stop(&machine);
  world.settle();
  assert!(world.system.is_actor_terminated(&machine));

  world.advance(millis(100));
  assert_eq!(count.load(Ordering::SeqCst), 0);
}

// `FSM.scala:895-912`: a default over the limit throws in the caller once the
// move is made, and the machine does not fail. The earlier state timer stays,
// and the new state takes its timeout.
#[test]
fn a_default_over_the_limit_panics_in_the_caller_and_keeps_the_earlier_state_timer() {
  let mut world = ClockWorld::with_deadlines(Some(OVER));
  world.fsm.set_state(Some(1), None, Some(millis(50)));
  let panic = world.panic_of(|fsm| fsm.set_state(Some(2), Some(7), None));
  assert_eq!(panic, Some(too_far("FSM state timeout")));
  assert_eq!(world.observed(), (2, 7, true));

  world.settle();
  assert_eq!(world.instances(), 1, "the machine restarted");
  assert!(!world.system.is_actor_terminated(&world.fsm.actor_ref()));
  world.advance(millis(49));
  assert_eq!(world.timeouts(), Vec::<String>::new());
  world.advance(millis(1));
  assert_eq!(world.timeouts(), ["timeout 2"]);
  assert_eq!((world.fsm.state_name(), world.fsm.state_data()), (3, 8));
  world.advance(millis(1_000));
  assert_eq!(world.timeouts(), ["timeout 2"]);
}

// `FSM.scala:906-911`: an explicit timeout stands in for the default, so a
// default over the limit is not looked at and only the explicit one is armed.
#[test]
fn an_explicit_timeout_stands_in_for_a_default_over_the_limit() {
  let mut world = ClockWorld::with_deadlines(Some(OVER));
  world.fsm.set_state(Some(1), None, Some(millis(50)));
  assert_eq!(world.panic_of(|fsm| fsm.set_state(Some(2), Some(7), Some(millis(200)))), None);
  assert_eq!(world.observed(), (2, 7, true));

  world.advance(millis(50));
  assert_eq!(world.timeouts(), ["timeout 2"]);
  world.advance(millis(149));
  assert_eq!(world.timeouts(), ["timeout 2"]);
  world.advance(millis(1));
  assert_eq!(world.timeouts(), ["timeout 2", "timeout 3"]);
  assert_eq!((world.fsm.state_name(), world.fsm.state_data()), (3, 9));
  world.advance(millis(1_000));
  assert_eq!(world.timeouts(), ["timeout 2", "timeout 3"]);
}

#[test]
fn set_state_with_a_valid_timeout_succeeds_after_a_queued_over_limit_control() {
  use fraktor_actor::kernel::actor::test_support::FsmControl;

  let world = ClockWorld::with_deadlines(None);
  let control = FsmControl::<u8, u32>::SetState { sequence: 0, state: Some(2), data: None, timeout: Some(OVER) };
  world.fsm.tell(control, world.system.dead_letters());
  world.fsm.set_state(None, Some(7), Some(millis(100)));
  assert_eq!(world.observed(), (2, 7, true));
}

// `FSM.scala:908`: an explicit timeout over the limit throws before the
// reference to the earlier state timer is replaced.
#[test]
fn an_explicit_timeout_over_the_limit_keeps_the_earlier_state_timer() {
  let mut world = ClockWorld::with_deadlines(None);
  world.fsm.set_state(Some(1), None, Some(millis(50)));
  let panic = world.panic_of(|fsm| fsm.set_state(Some(2), Some(7), Some(OVER)));
  assert_eq!(panic, Some(too_far("FSM state timeout")));
  assert_eq!(world.observed(), (2, 7, true));

  world.advance(millis(50));
  assert_eq!(world.instances(), 1, "the machine restarted");
  assert_eq!(world.timeouts(), ["timeout 2"]);
  assert_eq!((world.fsm.state_name(), world.fsm.state_data()), (3, 8));
}

// `FSM.scala:907`: an explicit `Long.MaxValue` nanoseconds arms nothing, not
// even a default, finite or over the limit, and the earlier state timer stays.
#[test]
fn an_explicit_i64_max_nanoseconds_arms_neither_itself_nor_the_default() {
  for default in [millis(100), OVER] {
    let mut world = ClockWorld::with_deadlines(Some(default));
    world.fsm.set_state(Some(1), None, Some(millis(50)));
    assert_eq!(world.panic_of(|fsm| fsm.set_state(Some(2), None, Some(I64_MAX_NANOS))), None, "{default:?}");
    assert_eq!(world.observed(), (2, 0, true), "{default:?}");

    world.advance(millis(50));
    assert_eq!(world.timeouts(), ["timeout 2"], "{default:?}");
    world.advance(millis(1_000));
    assert_eq!(world.timeouts(), ["timeout 2"], "{default:?}");
  }
}

// `FSM.scala:909-911`: a registered default of `Long.MaxValue` nanoseconds
// goes to the scheduler as any default does, which rejects it.
#[test]
fn a_default_of_i64_max_nanoseconds_panics_in_the_caller() {
  let mut world = ClockWorld::with_deadlines(Some(I64_MAX_NANOS));
  let panic = world.panic_of(|fsm| fsm.set_state(Some(2), Some(7), None));
  assert_eq!(
    panic,
    Some(
      "FSM state timeout: Task scheduled with [9223372036] seconds delay, which is too far in future, maximum delay \
       is [21474835] seconds"
        .to_string()
    )
  );

  world.settle();
  assert_eq!(world.observed(), (2, 7, false));
  assert_eq!(world.instances(), 1, "the machine restarted");
}

// `FSM.scala:887-888` and `:933-944`: the first move into a state with no state
// function cancels the named timers and the latest state timer, and nothing
// else. A later one does nothing while the stop reason is recorded; a move
// that succeeds clears it. `isStateTimerActive` stays true throughout, as
// `terminate` leaves `timeoutFuture` set.
#[test]
fn a_missing_state_cancels_the_timers_again_only_after_a_move_succeeds() {
  let mut world = ClockWorld::with_deadlines(None);
  let later = Duration::from_secs(60);
  world.fsm.set_state(Some(1), None, Some(millis(50)));
  world.fsm.set_state(Some(1), None, Some(millis(200)));
  world.fsm.start_single_timer("a", Message::new("a"), later);

  world.fsm.set_state(Some(NOWHERE), Some(100), None);
  assert_eq!(world.observed(), (1, 0, true));
  assert!(!world.fsm.is_timer_active("a"), "the first move into a missing state kept a named timer");

  world.fsm.start_single_timer("b", Message::new("b"), later);
  world.fsm.set_state(Some(NOWHERE), None, None);
  assert!(world.fsm.is_timer_active("b"), "a second move into a missing state cancelled a named timer");

  // The earlier state timer is still armed; taking its timeout is a move
  // that succeeds.
  world.advance(millis(49));
  assert_eq!(world.timeouts(), Vec::<String>::new());
  world.advance(millis(1));
  assert_eq!(world.timeouts(), ["timeout 1"]);
  assert!(world.fsm.is_timer_active("b"));

  world.fsm.set_state(Some(NOWHERE), None, None);
  assert!(!world.fsm.is_timer_active("b"), "a move into a missing state after a successful one kept a named timer");
  assert_eq!(world.observed(), (1, 1, true));

  world.advance(millis(1_000));
  assert_eq!(world.timeouts(), ["timeout 1"], "the latest state timer was not cancelled");
}
