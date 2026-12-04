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

//! Replays the runs of `specs/test_actor_ref.qnt` that read a `TestActorRef`
//! from its callers and follow its receive timeout (#384, #515).
//!
//! The driver performs each model action on a real `TestActorRef` and
//! compares, after every step, the last answer a caller got and the number of
//! `ReceiveTimeout` messages the actor received:
//!
//! - `initWith(true, period)`: a system with a manual clock, one tick being
//!   five seconds, and an actor whose `pre_start` sets a receive timeout of
//!   `period` ticks, or none for 0;
//! - `start`: `TestActorRef::from_props`, which returns once the actor runs;
//! - `tick`: the clock advances one tick and the system runs until idle;
//! - `startRead`, `deliverHead`, `finishRead`: one
//!   `TestActorRef::underlying_snapshot`, which sends its probe and waits for
//!   it;
//! - `requestStop`, `processStop`: the system stops the actor, and runs until
//!   idle;
//! - `checkFrom(c)`, `snapshotFrom(c)`: `TestActorRef::is_terminated` and
//!   `TestActorRef::underlying_snapshot` from the test, from inside another
//!   actor's `receive`, or from a thread that `receive` starts while it
//!   drives the system.
//!
//! The traces sit in `tests/fixtures/test_actor_ref/`, written by
//! `python3 scripts/test_actor_ref_traces.py`, with one file for
//! each broken version of the model; the replay must leave a broken version
//! at the step its broken rule decides, on the value that rule decides.

use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::kernel::actor::{Actor, ActorContext, Props, ReceiveTimeout, ReceiveTimeoutSetting};
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::Clock;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::TestActorRef;
use serde::Deserialize;

const SPEC_SYSTEM_NAME: &str = "TestActorRefMbt";
const SECONDS_PER_TICK: u64 = 5;
// The model's `Period`.
const PERIOD_TICKS: u64 = 2;
const ALREADY_BORROWED: &str = "already borrowed: re-entrant or concurrent use";
const UNDERLYING_TERMINATED: &str = "underlying actor is terminated";

#[derive(Debug, Deserialize)]
struct State {
  action: String,
  answer: String,
  timeouts: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  end_check_from_every_caller_test: Vec<State>,
  started_read_keeps_the_deadline_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct EndCheckBorrowsTraces {
  end_check_from_every_caller_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StartedReadRearmsTraces {
  started_read_keeps_the_deadline_test: Vec<State>,
}

fn traces() -> Traces {
  itf::from_str(include_str!("fixtures/test_actor_ref/callers_traces.json")).expect("decode the test_actor_ref traces")
}

#[derive(Default)]
struct SecondsClock(AtomicU64);

impl Clock for SecondsClock {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(self.0.load(Ordering::Relaxed))
  }
}

/// The actor under the `TestActorRef`: it sets its receive timeout when it
/// starts and counts the `ReceiveTimeout` messages.
struct Target {
  period: Option<Duration>,
  timeouts: Arc<AtomicUsize>,
}

impl Actor for Target {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    if let Some(period) = self.period {
      context.set_receive_timeout(ReceiveTimeoutSetting::Finite(period));
    }
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if message.is::<ReceiveTimeout>() {
      self.timeouts.fetch_add(1, Ordering::Relaxed);
    }
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(7u32))
  }
}

#[derive(Clone, Copy, Debug)]
enum Caller {
  Test,
  Inside,
  Other,
}

impl Caller {
  fn of(action: &str) -> Self {
    if action.ends_with("(\"test\")") {
      Self::Test
    } else if action.ends_with("(\"inside\")") {
      Self::Inside
    } else if action.ends_with("(\"other\")") {
      Self::Other
    } else {
      panic!("no caller in `{action}`")
    }
  }
}

#[derive(Clone, Copy)]
enum Read {
  End,
  Snapshot,
}

fn panic_text(payload: &(dyn Any + Send)) -> String {
  payload
    .downcast_ref::<&'static str>()
    .map(|text| (*text).to_string())
    .or_else(|| payload.downcast_ref::<String>().cloned())
    .unwrap_or_else(|| "<non-string panic>".to_string())
}

/// Reads `target` and answers what the model calls the answer.
fn answer(target: &TestActorRef, read: Read) -> String {
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| match read {
    | Read::End => target.is_terminated(),
    | Read::Snapshot => {
      let _: u32 = target.underlying_snapshot();
      false
    },
  }));
  match outcome {
    | Ok(true) => "terminated".to_string(),
    | Ok(false) => "live".to_string(),
    | Err(payload) => {
      let text = panic_text(payload.as_ref());
      if text.contains(ALREADY_BORROWED) {
        "refused".to_string()
      } else if text.contains(UNDERLYING_TERMINATED) {
        "terminated".to_string()
      } else {
        format!("panicked: {text}")
      }
    },
  }
}

/// Reads its target when it receives a message, from its own `receive` or
/// from a thread it starts there, and keeps the answer.
struct Observer {
  target: Arc<TestActorRef>,
  read: Read,
  concurrent: bool,
  seen: Arc<Mutex<Option<String>>>,
}

impl Actor for Observer {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {
    let read = || answer(&self.target, self.read);
    let seen = if self.concurrent { std::thread::scope(|scope| scope.spawn(read).join().unwrap()) } else { read() };
    *self.seen.lock().unwrap() = Some(seen);
  }
}

/// What the replay compares with each state of the model.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  answer: String,
  timeouts: i64,
}

impl Observed {
  fn of(state: &State) -> Self {
    Self { answer: state.answer.clone(), timeouts: state.timeouts }
  }
}

/// The first step whose state differs from the model's.
#[derive(Debug)]
struct Divergence {
  index: usize,
  action: String,
  model: Observed,
  seen: Observed,
}

struct Driver {
  spec: FraktorSpec,
  clock: Arc<SecondsClock>,
  period: Option<Duration>,
  timeouts: Arc<AtomicUsize>,
  target: Option<Arc<TestActorRef>>,
  reading: bool,
  answer: String,
}

impl Driver {
  fn new(init: &str) -> Self {
    let period = match init {
      | "initWith(true, Period)" => Some(Duration::from_secs(PERIOD_TICKS * SECONDS_PER_TICK)),
      | "initWith(true, 0)" => None,
      | other => panic!("unexpected first action `{other}`"),
    };
    let spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let clock = Arc::new(SecondsClock::default());
    spec.system().set_clock(clock.clone());
    Self { spec, clock, period, timeouts: Arc::default(), target: None, reading: false, answer: "none".to_string() }
  }

  fn target(&self) -> &Arc<TestActorRef> {
    self.target.as_ref().expect("the model starts the actor first")
  }

  fn observed(&self) -> Observed {
    Observed {
      answer: self.answer.clone(),
      timeouts: i64::try_from(self.timeouts.load(Ordering::Relaxed)).expect("a small count"),
    }
  }

  fn read_from(&mut self, caller: Caller, read: Read) -> String {
    let concurrent = match caller {
      | Caller::Test => return answer(self.target(), read),
      | Caller::Inside => false,
      | Caller::Other => true,
    };
    let seen = Arc::new(Mutex::new(None));
    let (target, slot) = (Arc::clone(self.target()), Arc::clone(&seen));
    let observer = self.spec.system_mut().actor_of(Props::new(move || Observer {
      target: Arc::clone(&target),
      read,
      concurrent,
      seen: Arc::clone(&slot),
    }));
    observer.tell("read", self.spec.system().dead_letters());
    self.spec.system_mut().run_until_idle();
    let answer = seen.lock().unwrap().take();
    answer.expect("the observer read its target")
  }

  fn step(&mut self, action: &str) {
    match action {
      | "start" => {
        let (period, timeouts) = (self.period, Arc::clone(&self.timeouts));
        let props = Props::new(move || Target { period, timeouts: Arc::clone(&timeouts) });
        self.target = Some(Arc::new(TestActorRef::from_props(self.spec.system_mut(), props)));
      },
      | "tick" => {
        self.clock.0.fetch_add(SECONDS_PER_TICK, Ordering::Relaxed);
        self.spec.system_mut().run_until_idle();
      },
      | "startRead" => {
        let _: u32 = self.target().underlying_snapshot();
        self.reading = true;
      },
      | "deliverHead" => assert!(self.reading, "the replay delivers only the probe of a read"),
      | "finishRead" => {
        assert!(self.reading, "a read finishes after it started");
        self.reading = false;
      },
      | "requestStop" => {
        let target = self.target().actor_ref();
        self.spec.system_mut().stop(&target);
      },
      | "processStop" => self.spec.system_mut().run_until_idle(),
      | _ if action.starts_with("checkFrom(") => self.answer = self.read_from(Caller::of(action), Read::End),
      | _ if action.starts_with("snapshotFrom(") => self.answer = self.read_from(Caller::of(action), Read::Snapshot),
      | other => panic!("the replay has no step for `{other}`"),
    }
  }
}

/// Replays `states` up to the first step whose state differs from the
/// model's, and answers that step.
fn replay(states: &[State]) -> Result<(), Divergence> {
  let (first, rest) = states.split_first().expect("the run has states");
  let mut driver = Driver::new(&first.action);
  let mut divergence = None;
  for (index, state) in rest.iter().enumerate() {
    driver.step(&state.action);
    let (model, seen) = (Observed::of(state), driver.observed());
    if model != seen {
      divergence = Some(Divergence { index: index + 1, action: state.action.clone(), model, seen });
      break;
    }
  }
  driver.spec.terminate();
  divergence.map_or(Ok(()), Err)
}

#[test]
fn the_end_of_the_actor_answers_every_caller() {
  if let Err(divergence) = replay(&traces().end_check_from_every_caller_test) {
    panic!("{divergence:?}");
  }
}

#[test]
fn a_read_of_the_started_actor_keeps_the_receive_timeout() {
  if let Err(divergence) = replay(&traces().started_read_keeps_the_deadline_test) {
    panic!("{divergence:?}");
  }
}

// Negative control: the check of the end borrows the system, as before #384,
// so the model refuses the caller inside another actor's `receive`; the
// `TestActorRef` answers it.
#[test]
fn the_replay_rejects_an_end_check_that_borrows_the_system() {
  let traces: EndCheckBorrowsTraces =
    itf::from_str(include_str!("fixtures/test_actor_ref/callers_end_check_borrows_traces.json"))
      .expect("decode the end check mutant");
  let divergence = replay(&traces.end_check_from_every_caller_test).expect_err("the mutant is rejected");
  assert!(
    divergence.index == 3
      && divergence.action == "checkFrom(\"inside\")"
      && divergence.model.answer == "refused"
      && divergence.seen.answer == "live",
    "{divergence:?}"
  );
}

// Negative control: a read of the started actor moves the receive timeout,
// as before #515, so the model has no `ReceiveTimeout` one period after the
// start; the actor gets it then.
#[test]
fn the_replay_rejects_a_read_that_moves_the_receive_timeout() {
  let traces: StartedReadRearmsTraces =
    itf::from_str(include_str!("fixtures/test_actor_ref/callers_started_read_rearms_traces.json"))
      .expect("decode the receive timeout mutant");
  let divergence = replay(&traces.started_read_keeps_the_deadline_test).expect_err("the mutant is rejected");
  assert!(
    divergence.index == 6
      && divergence.action == "tick"
      && divergence.model.timeouts == 0
      && divergence.seen.timeouts == 1,
    "{divergence:?}"
  );
}
