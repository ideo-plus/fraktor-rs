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

// Replays the runs of `specs/bounded_blocking_queue.qnt` (#1385) from the
// fixture `bounded_blocking_queue_traces.json` (written by
// scripts/quint_run_fixtures.py) on a real `BoundedBlockingQueue`.
//
// Each `put` and `take` of a run runs on a thread of its own, since it may
// wait; `offer`, `poll`, `clear`, and the signals from outside run on the
// replay's thread. The spec's `wakePutter` and `wakeTaker` steps are what a
// woken thread does by itself, so the replay makes no call for them. It
// compares the queue with a state of the run once every thread has returned
// or waits on a condition, which is where the run's state has no woken
// waiter. The conditions count their enrolled waiters for that.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

// The bundle defines the execution host the kernel links against.
use fraktor_actor as _;
use fraktor_actor_adaptor_std::CondvarQueueCondition;
use fraktor_actor_kernel::kernel::bounded_blocking_queue::BoundedBlockingQueue;
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::{ConditionTicket, QueueCondition};
use serde::Deserialize;

const CAPACITY: usize = 2;
// How long the replay waits for the threads to settle.
const SETTLE: Duration = Duration::from_secs(5);

// A condition that counts the waiters a signal has not reached yet. The
// count and the condition change under one lock, so a signal never falls
// between them.
#[derive(Default)]
struct CountingCondition {
  enrolled: Mutex<usize>,
  condition: CondvarQueueCondition,
}

impl CountingCondition {
  fn waiting(&self) -> usize {
    *self.enrolled.lock().unwrap()
  }
}

impl QueueCondition for CountingCondition {
  fn enroll(&self) -> ConditionTicket {
    let mut enrolled = self.enrolled.lock().unwrap();
    *enrolled += 1;
    self.condition.enroll()
  }

  fn await_signal(&self, ticket: ConditionTicket) {
    self.condition.await_signal(ticket);
  }

  fn await_signal_for(&self, ticket: ConditionTicket, timeout: Duration) -> Duration {
    self.condition.await_signal_for(ticket, timeout)
  }

  fn signal(&self) {
    let mut enrolled = self.enrolled.lock().unwrap();
    *enrolled = enrolled.saturating_sub(1);
    self.condition.signal();
  }

  fn signal_all(&self) {
    let mut enrolled = self.enrolled.lock().unwrap();
    *enrolled = 0;
    self.condition.signal_all();
  }
}

struct Shared(Arc<CountingCondition>);

impl QueueCondition for Shared {
  fn enroll(&self) -> ConditionTicket {
    self.0.enroll()
  }

  fn await_signal(&self, ticket: ConditionTicket) {
    self.0.await_signal(ticket);
  }

  fn await_signal_for(&self, ticket: ConditionTicket, timeout: Duration) -> Duration {
    self.0.await_signal_for(ticket, timeout)
  }

  fn signal(&self) {
    self.0.signal();
  }

  fn signal_all(&self) {
    self.0.signal_all();
  }
}

type Queue = BoundedBlockingQueue<i64, VecDeque<i64>>;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  queue: Vec<i64>,
  parked_putters: Vec<i64>,
  woken_putters: Vec<i64>,
  parked_takers: Vec<i64>,
  woken_takers: Vec<i64>,
  received: Vec<(i64, i64)>,
  last_polled: i64,
  last_offer_accepted: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
  queue: Vec<i64>,
  parked_putters: Vec<i64>,
  parked_takers: Vec<i64>,
  received: BTreeMap<i64, i64>,
  last_polled: i64,
  last_offer_accepted: bool,
}

impl Row {
  const fn settled(&self) -> bool {
    self.woken_putters.is_empty() && self.woken_takers.is_empty()
  }

  fn expected(&self) -> Observed {
    let mut parked_putters = self.parked_putters.clone();
    parked_putters.sort_unstable();
    let mut parked_takers = self.parked_takers.clone();
    parked_takers.sort_unstable();
    Observed {
      queue: self.queue.clone(),
      parked_putters,
      parked_takers,
      received: self.received.iter().copied().collect(),
      last_polled: self.last_polled,
      last_offer_accepted: self.last_offer_accepted,
    }
  }
}

enum Departure {
  // The threads did not settle: one neither returned nor waits.
  Unsettled { index: usize, action: String },
  State { index: usize, action: String, expected: Box<Observed>, observed: Box<Observed> },
}

impl fmt::Display for Departure {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Unsettled { index, action } => write!(f, "step {index} ({action}): the threads did not settle"),
      | Self::State { index, action, expected, observed } => {
        write!(f, "step {index} ({action}): the run expects {expected:?}, the queue shows {observed:?}")
      },
    }
  }
}

struct World {
  queue: Arc<Queue>,
  not_empty: Arc<CountingCondition>,
  not_full: Arc<CountingCondition>,
  putters: Vec<(i64, JoinHandle<()>)>,
  takers: Vec<(i64, JoinHandle<i64>)>,
  received: BTreeMap<i64, i64>,
  next_value: i64,
  next_taker: i64,
  last_polled: i64,
  last_offer_accepted: bool,
}

impl World {
  fn new() -> Self {
    let not_empty = Arc::new(CountingCondition::default());
    let not_full = Arc::new(CountingCondition::default());
    let queue = BoundedBlockingQueue::with_conditions(
      CAPACITY,
      Some(VecDeque::new()),
      &SpinLockFactory,
      Box::new(Shared(Arc::clone(&not_empty))),
      Box::new(Shared(Arc::clone(&not_full))),
    );
    Self {
      queue: Arc::new(queue),
      not_empty,
      not_full,
      putters: Vec::new(),
      takers: Vec::new(),
      received: BTreeMap::new(),
      next_value: 0,
      next_taker: 0,
      last_polled: -1,
      last_offer_accepted: false,
    }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "init" | "wakePutter" | "wakeTaker" => {},
      | "putElement" => {
        let value = self.next_value;
        self.next_value += 1;
        let queue = Arc::clone(&self.queue);
        self.putters.push((value, thread::spawn(move || queue.put(value))));
      },
      | "takeElement" => {
        let taker = self.next_taker;
        self.next_taker += 1;
        let queue = Arc::clone(&self.queue);
        self.takers.push((taker, thread::spawn(move || queue.take())));
      },
      | "offer" => {
        let value = self.next_value;
        self.next_value += 1;
        self.last_offer_accepted = self.queue.offer(value).is_ok();
      },
      | "pollElement" => self.last_polled = self.queue.poll().unwrap_or(-1),
      | "clear" => self.queue.clear(),
      | "signalNotFullFromOutside" => self.not_full.signal(),
      | "signalNotEmptyFromOutside" => self.not_empty.signal(),
      | other => panic!("the replay has no call for `{other}`"),
    }
  }

  // Joins the threads that returned, and answers whether every other one
  // waits on a condition.
  fn settled(&mut self) -> bool {
    let (done, waiting): (Vec<_>, Vec<_>) = self.putters.drain(..).partition(|(_, handle)| handle.is_finished());
    self.putters = waiting;
    for (_, handle) in done {
      handle.join().expect("a putter returned");
    }
    let (done, waiting): (Vec<_>, Vec<_>) = self.takers.drain(..).partition(|(_, handle)| handle.is_finished());
    self.takers = waiting;
    for (taker, handle) in done {
      self.received.insert(taker, handle.join().expect("a taker returned"));
    }
    self.putters.len() + self.takers.len() == self.not_full.waiting() + self.not_empty.waiting()
  }

  fn settle(&mut self) -> bool {
    let deadline = Instant::now() + SETTLE;
    while Instant::now() < deadline {
      if self.settled() {
        return true;
      }
      thread::sleep(Duration::from_millis(1));
    }
    false
  }

  fn observe(&self) -> Observed {
    let mut parked_putters: Vec<i64> = self.putters.iter().map(|(value, _)| *value).collect();
    parked_putters.sort_unstable();
    let mut parked_takers: Vec<i64> = self.takers.iter().map(|(taker, _)| *taker).collect();
    parked_takers.sort_unstable();
    Observed {
      queue: self.queue.to_vec(),
      parked_putters,
      parked_takers,
      received: self.received.clone(),
      last_polled: self.last_polled,
      last_offer_accepted: self.last_offer_accepted,
    }
  }
}

impl Drop for World {
  // Lets every waiting thread return, so that no thread outlives the run.
  fn drop(&mut self) {
    let deadline = Instant::now() + SETTLE;
    while !(self.putters.is_empty() && self.takers.is_empty()) && Instant::now() < deadline {
      if !self.putters.is_empty() {
        self.queue.clear();
      }
      if !self.takers.is_empty() {
        let _refused = self.queue.offer(-1);
      }
      self.settled();
      thread::sleep(Duration::from_millis(1));
    }
  }
}

fn replay(rows: &[Row]) -> Result<(), Departure> {
  let mut world = World::new();
  for (index, row) in rows.iter().enumerate() {
    world.apply(&row.action);
    if !row.settled() {
      continue;
    }
    if !world.settle() {
      return Err(Departure::Unsettled { index, action: row.action.clone() });
    }
    let observed = world.observe();
    if observed != row.expected() {
      return Err(Departure::State {
        index,
        action: row.action.clone(),
        expected: Box::new(row.expected()),
        observed: Box::new(observed),
      });
    }
  }
  Ok(())
}

// The runs of a fixture; a mutant keeps only the runs it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  put_then_take_test: Option<Vec<Row>>,
  put_blocks_until_take_test: Option<Vec<Row>>,
  take_blocks_until_put_test: Option<Vec<Row>>,
  offer_refuses_when_full_test: Option<Vec<Row>>,
  poll_wakes_putter_test: Option<Vec<Row>>,
  woken_putter_checks_again_test: Option<Vec<Row>>,
  woken_taker_checks_again_test: Option<Vec<Row>>,
  clear_wakes_putter_test: Option<Vec<Row>>,
  putters_wake_in_enrolment_order_test: Option<Vec<Row>>,
  takers_wake_in_enrolment_order_test: Option<Vec<Row>>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(json).expect("decode the bounded blocking queue traces");
  [
    ("putThenTakeTest", runs.put_then_take_test),
    ("putBlocksUntilTakeTest", runs.put_blocks_until_take_test),
    ("takeBlocksUntilPutTest", runs.take_blocks_until_put_test),
    ("offerRefusesWhenFullTest", runs.offer_refuses_when_full_test),
    ("pollWakesPutterTest", runs.poll_wakes_putter_test),
    ("wokenPutterChecksAgainTest", runs.woken_putter_checks_again_test),
    ("wokenTakerChecksAgainTest", runs.woken_taker_checks_again_test),
    ("clearWakesPutterTest", runs.clear_wakes_putter_test),
    ("puttersWakeInEnrolmentOrderTest", runs.putters_wake_in_enrolment_order_test),
    ("takersWakeInEnrolmentOrderTest", runs.takers_wake_in_enrolment_order_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

#[test]
fn bounded_blocking_queue_replays_the_runs() {
  let runs = runs(include_str!("bounded_blocking_queue_traces.json"));
  assert_eq!(runs.len(), 10, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay(&rows) {
      panic!("{run}: {departure}");
    }
  }
}

#[test]
fn bounded_blocking_queue_rejects_each_mutant() {
  for (mutant, json) in [
    ("signal_dropped", include_str!("bounded_blocking_queue_signal_dropped_traces.json")),
    ("poll_no_signal", include_str!("bounded_blocking_queue_poll_no_signal_traces.json")),
    ("put_no_signal", include_str!("bounded_blocking_queue_put_no_signal_traces.json")),
    ("no_recheck", include_str!("bounded_blocking_queue_no_recheck_traces.json")),
  ] {
    let runs = runs(json);
    assert!(!runs.is_empty(), "{mutant}: the fixture holds runs of the mutant");
    for (run, rows) in runs {
      // The queue wakes the waiter, or makes it check the size again, where
      // the mutant does not: the state departs, and the threads settle.
      match replay(&rows) {
        | Err(Departure::State { .. }) => {},
        | Err(departure) => panic!("{mutant} {run}: departs elsewhere: {departure}"),
        | Ok(()) => panic!("{mutant} {run}: the queue follows the mutant"),
      }
    }
  }
}
