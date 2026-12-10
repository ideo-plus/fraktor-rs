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

//! Unit tests for the permit of a system whose callers wait for it (#256).

use alloc::boxed::Box;
use alloc::vec;
use alloc::vec::Vec;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc;
use std::sync::Mutex;
use std::thread;
use std::time::Duration;

use fraktor_actor_port::{WakeSignal, WakeSignalFactory};

use super::{holds_waiting_permit, release_hold, take_hold, GatedExecutor, WAITING_HOLDS};
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::address::Address;
use crate::kernel::executor::Executor;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{ChannelBoundary, CondvarSignal};

use core::hint;
use std::string::String;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Instant;
const WAIT: Duration = Duration::from_secs(5);
const SETTLE: Duration = Duration::from_millis(100);

impl GatedExecutor {
  /// Returns how many callers wait for the permit.
  pub(crate) fn waiter_count(&self) -> usize {
    self.waiting.as_ref().map_or(0, |waiting| waiting.state.lock().waiters.len())
      + self.calling_thread_waiters.load(portable_atomic::Ordering::Acquire)
  }

  /// Returns how many calling-thread runs hold the permit.
  pub(crate) fn calling_thread_run_count(&self) -> usize {
    self.calling_thread_runs.load(portable_atomic::Ordering::Acquire)
  }
}

struct Signals;

impl WakeSignalFactory for Signals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

fn executor() -> Executor {
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "Issue256")));
  Executor::new(root, Arc::new(ChannelBoundary::new()))
}

fn waiting_gate() -> Arc<GatedExecutor> {
  Arc::new(GatedExecutor::with_waiting(executor(), Arc::new(Signals)))
}

/// Waits until `count` callers wait for the permit of `gate`.
fn await_waiters(gate: &GatedExecutor, count: usize) {
  let deadline = Instant::now() + WAIT;
  while gate.waiter_count() < count {
    assert!(std::time::Instant::now() < deadline, "{count} callers never waited for the permit");
    thread::yield_now();
  }
}

/// Takes the permit of `gate` on a new thread, reports it on `taken`, and
/// holds it until `release` says so.
fn hold_on_another_thread(
  gate: &Arc<GatedExecutor>,
  name: &'static str,
  taken: mpsc::Sender<&'static str>,
) -> (mpsc::Sender<()>, thread::JoinHandle<()>) {
  let (release, released) = mpsc::channel();
  let gate = Arc::clone(gate);
  let handle = thread::spawn(move || {
    let permit = gate.take_permit();
    taken.send(name).unwrap();
    released.recv_timeout(WAIT).unwrap();
    drop(permit);
  });
  (release, handle)
}

#[test]
fn another_thread_waits_for_the_permit_and_takes_it_when_it_is_given_back() {
  let gate = waiting_gate();
  let (taken, takes) = mpsc::channel();
  let (release_first, first) = hold_on_another_thread(&gate, "first", taken.clone());
  assert_eq!(takes.recv_timeout(WAIT).unwrap(), "first");

  let (release_second, second) = hold_on_another_thread(&gate, "second", taken);
  assert!(takes.recv_timeout(SETTLE).is_err(), "the second thread took a permit the first holds");

  release_first.send(()).unwrap();
  assert_eq!(takes.recv_timeout(WAIT).unwrap(), "second");
  release_second.send(()).unwrap();
  first.join().unwrap();
  second.join().unwrap();
}

#[test]
fn the_permit_goes_to_the_thread_that_waited_longest() {
  let gate = waiting_gate();
  let (taken, takes) = mpsc::channel();
  let (release_first, first) = hold_on_another_thread(&gate, "first", taken.clone());
  assert_eq!(takes.recv_timeout(WAIT).unwrap(), "first");
  let (release_second, second) = hold_on_another_thread(&gate, "second", taken.clone());
  await_waiters(&gate, 1);
  let (release_third, third) = hold_on_another_thread(&gate, "third", taken);
  await_waiters(&gate, 2);

  release_first.send(()).unwrap();
  assert_eq!(takes.recv_timeout(WAIT).unwrap(), "second");
  release_second.send(()).unwrap();
  assert_eq!(takes.recv_timeout(WAIT).unwrap(), "third");
  release_third.send(()).unwrap();
  for handle in [first, second, third] {
    handle.join().unwrap();
  }
}

#[test]
fn a_permit_given_back_to_a_waiter_is_not_free_for_a_later_try() {
  let gate = waiting_gate();
  let (taken, takes) = mpsc::channel();
  let (release_first, first) = hold_on_another_thread(&gate, "first", taken.clone());
  takes.recv_timeout(WAIT).unwrap();
  let (release_second, second) = hold_on_another_thread(&gate, "second", taken);
  await_waiters(&gate, 1);

  release_first.send(()).unwrap();
  assert_eq!(takes.recv_timeout(WAIT).unwrap(), "second");
  assert!(gate.try_take_permit().is_none(), "the permit was free while the second thread held it");
  release_second.send(()).unwrap();
  first.join().unwrap();
  second.join().unwrap();
  assert!(gate.try_take_permit().is_some());
}

#[test]
fn a_thread_that_holds_one_waiting_permit_is_refused_another_instead_of_waiting() {
  let first_gate = waiting_gate();
  let second_gate = waiting_gate();
  let (taken, takes) = mpsc::channel();
  let (release, holder) = hold_on_another_thread(&second_gate, "holder", taken);
  takes.recv_timeout(WAIT).unwrap();

  let held = first_gate.take_permit();
  let refused = catch_unwind(AssertUnwindSafe(|| drop(second_gate.take_permit())));
  drop(held);

  let payload = refused.expect_err("a holder waited for another permit");
  let message = payload.downcast_ref::<&str>().copied().unwrap_or_default();
  assert!(message.contains("already borrowed"), "{message}");
  release.send(()).unwrap();
  holder.join().unwrap();
}

#[test]
fn a_gate_without_waiters_still_refuses_another_thread_at_once() {
  let gate = Arc::new(GatedExecutor::new(executor()));
  let (taken, takes) = mpsc::channel();
  let (release, holder) = hold_on_another_thread(&gate, "holder", taken);
  takes.recv_timeout(WAIT).unwrap();

  let refused = catch_unwind(AssertUnwindSafe(|| drop(gate.take_permit())));

  assert!(refused.is_err(), "a system without DispatcherPrerequisites waited");
  release.send(()).unwrap();
  holder.join().unwrap();
}

#[test]
fn a_caller_that_sleeps_gives_the_permit_to_a_waiter_and_takes_it_back_after() {
  let gate = waiting_gate();
  let (asleep, sleeping) = mpsc::channel();
  let (wake, woken) = mpsc::channel::<()>();
  let order = Arc::new(Mutex::new(Vec::new()));
  let sleeper = {
    let gate = Arc::clone(&gate);
    let order = Arc::clone(&order);
    thread::spawn(move || {
      Executor::lend(&gate, |_| {
        gate.sleep_released(|| {
          asleep.send(()).unwrap();
          woken.recv_timeout(WAIT).unwrap();
        });
        order.lock().unwrap().push("sleeper after its sleep");
      });
    })
  };
  sleeping.recv_timeout(WAIT).unwrap();

  Executor::lend(&gate, |_| order.lock().unwrap().push("another thread while the sleeper sleeps"));
  wake.send(()).unwrap();
  sleeper.join().unwrap();

  assert_eq!(*order.lock().unwrap(), vec!["another thread while the sleeper sleeps", "sleeper after its sleep"]);
}

#[test]
fn a_call_that_reuses_the_permit_sleeps_holding_it() {
  let gate = waiting_gate();
  let (asleep, sleeping) = mpsc::channel();
  let (wake, woken) = mpsc::channel::<()>();
  let sleeper = {
    let gate = Arc::clone(&gate);
    thread::spawn(move || {
      Executor::lend(&gate, |_| {
        Executor::lend(&gate, |_| {
          gate.sleep_released(|| {
            asleep.send(()).unwrap();
            woken.recv_timeout(WAIT).unwrap();
          });
        });
      });
    })
  };
  sleeping.recv_timeout(WAIT).unwrap();

  assert!(gate.try_take_permit().is_none(), "a nested call gave back the permit of the call around it");
  wake.send(()).unwrap();
  sleeper.join().unwrap();
}

#[test]
fn a_calling_thread_run_that_sleeps_gives_the_permit_to_a_waiter() {
  // One calling-thread run holds one permit (`ctOwner` in
  // `execution_permit.qnt`): its mark must not count as a second hold, or
  // the sleep keeps the permit while another thread waits for it (#259).
  let gate = waiting_gate();
  let (asleep, sleeping) = mpsc::channel();
  let (wake, woken) = mpsc::channel::<()>();
  let order = Arc::new(Mutex::new(Vec::new()));
  let sleeper = {
    let gate = Arc::clone(&gate);
    let order = Arc::clone(&order);
    thread::spawn(move || {
      Executor::try_lend_calling_thread(&gate, |_| {
        gate.sleep_released(|| {
          asleep.send(()).unwrap();
          woken.recv_timeout(WAIT).unwrap();
        });
        order.lock().unwrap().push("calling-thread run after its sleep");
      })
      .expect("the calling-thread run took the free permit");
    })
  };
  sleeping.recv_timeout(WAIT).unwrap();

  Executor::lend(&gate, |_| order.lock().unwrap().push("another thread while the run sleeps"));
  wake.send(()).unwrap();
  sleeper.join().unwrap();

  assert_eq!(*order.lock().unwrap(), vec!["another thread while the run sleeps", "calling-thread run after its sleep"]);
}

#[test]
fn a_driver_keeps_waiting_while_calling_thread_runs_follow_each_other() {
  // A driver that waited for one calling-thread run must keep waiting when
  // the next run takes the permit before it does, instead of panicking with
  // "already borrowed" (#259).
  let gate = Arc::new(GatedExecutor::new(executor()));
  let stop = Arc::new(AtomicBool::new(false));
  let runner = {
    let gate = Arc::clone(&gate);
    let stop = Arc::clone(&stop);
    thread::spawn(move || {
      while !stop.load(Ordering::Acquire) {
        Executor::try_lend_calling_thread(&gate, |_| hint::spin_loop());
      }
    })
  };
  await_calling_thread_run(&gate);

  let driven = catch_unwind(AssertUnwindSafe(|| {
    for _ in 0..200_000 {
      drop(gate.take_permit());
    }
  }));
  stop.store(true, Ordering::Release);
  runner.join().unwrap();

  assert!(driven.is_ok(), "a driver panicked between two calling-thread runs");
  assert_eq!(gate.waiter_count(), 0);
}

/// Waits until a calling-thread run on another thread marks `gate`.
fn await_calling_thread_run(gate: &GatedExecutor) {
  let deadline = Instant::now() + WAIT;
  while gate.calling_thread_run_count() == 0 {
    assert!(std::time::Instant::now() < deadline, "no calling-thread run marked the gate");
    thread::yield_now();
  }
}

#[test]
fn reentering_waiting_holds_panics_with_the_name_and_both_places() {
  let (done_tx, done_rx) = mpsc::channel();
  thread::spawn(move || {
    let outer_line = line!() + 1;
    let unwound = catch_unwind(AssertUnwindSafe(|| WAITING_HOLDS.with(|_| WAITING_HOLDS.with(|holds| holds.len()))));
    let message = unwound.map_err(|payload| {
      payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|text| String::from(*text)))
        .unwrap_or_default()
    });
    done_tx.send((message, outer_line)).expect("report the outcome");
  });

  let (message, line) = done_rx.recv_timeout(WAIT).expect("the re-entry returned instead of hanging");
  let message = message.expect_err("the re-entry panicked");
  assert!(message.contains("lock `GatedExecutor::waiting_holds` taken again at"), "{message}");
  assert!(message.contains(&std::format!("gated_executor_test.rs:{line}:")), "{message}");
  assert_eq!(message.matches("gated_executor_test.rs:").count(), 2, "both places are named: {message}");

  let synthetic_context = usize::MAX - 1962;
  take_hold(Some(synthetic_context));
  assert!(holds_waiting_permit(synthetic_context), "the unwind freed WAITING_HOLDS");
  release_hold(Some(synthetic_context));
  assert!(!holds_waiting_permit(synthetic_context));
}
