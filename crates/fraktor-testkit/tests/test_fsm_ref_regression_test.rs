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

use core::time::Duration;

use std::panic::catch_unwind;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::adaptor::UnwindCatcher;
use fraktor_actor::kernel::actor::{Actor, ActorContext, Fsm, FsmState, FsmView, Props, StateTimeout};
use fraktor_actor::kernel::actor_path::ActorPath;
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::actor_system::ActorSystem;
use fraktor_actor::kernel::message::Message;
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
struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
  fn new() -> Self {
    Self(Arc::new(AtomicU64::new(Duration::from_secs(1).as_nanos() as u64)))
  }

  fn advance(&self, by: Duration) {
    self.0.fetch_add(by.as_nanos() as u64, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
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
    let mut system =
      ActorSystem::with_failure_catcher(CLOCK_SYSTEM_NAME, Arc::new(ChannelBoundary::new()), Arc::new(UnwindCatcher));
    let clock = ManualClock::new();
    system.set_clock(Arc::new(clock.clone()));
    let log: Log = Log::default();
    let machine_log = log.clone();
    let fsm = TestFsmRef::new(&mut system, move || clock_machine(machine_log.clone()));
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
