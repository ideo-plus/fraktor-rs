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

//! The standard library's deadline timer: the real-time timer an `ask` keeps
//! its watchers' deadline with, and the threads that deliver what a deadline
//! ends (#948 plan C', moved here for #931 S10, A2).
//!
//! Pekko keeps an ask's deadline on a scheduler that runs on its own thread in
//! real time (`AskSupport.scala:725-742`), so a watcher of the ask's temporary
//! reply handle gets its notice at the deadline whether or not anyone drives
//! the system. This timer does the same without the kernel's scheduler: it
//! reads `Instant`, never a boundary's clock, and runs each decision on its
//! own thread; the deliveries a decision hands back, which may call user
//! code, go to the delivery threads, so a watcher that blocks does not delay
//! another ask's deadline.

use alloc::boxed::Box;
use alloc::collections::BinaryHeap;
use alloc::string::String;
use alloc::sync::Arc;
use core::cmp::{Ordering, Reverse};
use core::sync::atomic::{AtomicU64, AtomicU8};
use core::time::Duration;
use std::sync::{mpsc, Condvar, Mutex, MutexGuard, OnceLock};
use std::time::Instant;

use fraktor_actor_port::{DeadlineDecision, DeadlineJob, DeadlineTimer};

use crate::StdExecutionHost;

#[cfg(test)]
#[path = "deadline_test.rs"]
mod tests;

/// A decision that neither ran nor was cancelled yet.
const PENDING: u8 = 0;
/// A decision that a stop cancelled before it ran.
const CANCELLED: u8 = 1;
/// A decision the timer claimed and ran.
const RAN: u8 = 2;

/// How many threads deliver notices, so that one blocked watcher leaves
/// another delivery free.
const DELIVERY_THREADS: usize = 2;

impl DeadlineTimer for StdExecutionHost {
  fn schedule_after(&self, delay: Duration, decide: DeadlineDecision) -> DeadlineJob {
    let handle = schedule_cancellable(delay, decide);
    Box::new(move || {
      handle.cancel();
    })
  }
}

/// Runs `decide` once, `delay` from now, and returns the handle that stops
/// it. A delay too long for `Instant` never comes.
fn schedule_cancellable(delay: Duration, decide: DeadlineDecision) -> TimerCancel {
  let state = Arc::new(AtomicU8::new(PENDING));
  if let Some(at) = Instant::now().checked_add(delay) {
    timer().push(at, Arc::clone(&state), decide);
  }
  TimerCancel { state }
}

/// Runs `job` soon on a delivery thread, where it may call user code.
#[cfg_attr(
  not(test),
  expect(
    clippy::expect_used,
    reason = "OS がスレッドを作れないのは回復できない失敗で、std::thread::spawn と同じく panic で伝える。受け手を持つ配送のスレッドは終わらないので、static の channel への送信は失敗しない"
  )
)]
fn deliver(job: DeadlineJob) {
  static DELIVERY: OnceLock<mpsc::Sender<DeadlineJob>> = OnceLock::new();
  let sender = DELIVERY.get_or_init(|| {
    let (sender, receiver) = mpsc::channel::<DeadlineJob>();
    let receiver = Arc::new(Mutex::new(receiver));
    for _ in 0..DELIVERY_THREADS {
      let receiver = Arc::clone(&receiver);
      std::thread::Builder::new()
        .name(String::from("fraktor-ask-death-watch"))
        .spawn(move || loop {
          let next = lock(&receiver).recv();
          let Ok(job) = next else {
            break;
          };
          drop(std::panic::catch_unwind(std::panic::AssertUnwindSafe(job)));
        })
        .expect("failed to start ask DeathWatch delivery");
    }
    sender
  });
  sender.send(job).expect("ask DeathWatch delivery remains available");
}

#[cfg_attr(
  not(test),
  expect(
    clippy::expect_used,
    reason = "OS がスレッドを作れないのは回復できない失敗で、std::thread::spawn と同じく panic で伝える"
  )
)]
fn timer() -> &'static Timer {
  static TIMER: OnceLock<Arc<Timer>> = OnceLock::new();
  TIMER.get_or_init(|| {
    let timer =
      Arc::new(Timer { queue: Mutex::new(BinaryHeap::new()), next: AtomicU64::new(0), arrival: Condvar::new() });
    let running = Arc::clone(&timer);
    std::thread::Builder::new()
      .name(String::from("fraktor-ask-timer"))
      .spawn(move || running.run())
      .expect("failed to start the ask timer");
    timer
  })
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The decisions waiting for their time, earliest first.
struct Timer {
  queue: Mutex<BinaryHeap<Reverse<Entry>>>,
  next: AtomicU64,
  arrival: Condvar,
}

impl Timer {
  fn push(&self, at: Instant, state: Arc<AtomicU8>, decide: DeadlineDecision) {
    let order = self.next.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
    lock(&self.queue).push(Reverse(Entry { at, order, state, decide }));
    self.arrival.notify_one();
  }

  /// Sleeps until the earliest decision is due and runs it, without holding
  /// the queue, so a decision may schedule the next one. What it hands back
  /// goes to the delivery threads.
  fn run(&self) -> ! {
    let mut queue = lock(&self.queue);
    loop {
      let Some(Reverse(earliest)) = queue.peek() else {
        queue = self.arrival.wait(queue).unwrap_or_else(|poisoned| poisoned.into_inner());
        continue;
      };
      let now = Instant::now();
      if earliest.at > now {
        let left = earliest.at - now;
        queue = self.arrival.wait_timeout(queue, left).unwrap_or_else(|poisoned| poisoned.into_inner()).0;
        continue;
      }
      let Some(Reverse(due)) = queue.pop() else {
        continue;
      };
      drop(queue);
      // Claiming the decision and `cancel` race on one transition from
      // pending, so exactly one of them wins: a cancel that returns `true`
      // stops the decision and its delivery, and a decision that runs makes a
      // later cancel return `false`.
      if claim(&due.state, RAN) {
        if let Ok(Some(delivery)) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(due.decide)) {
          deliver(delivery);
        }
      }
      queue = lock(&self.queue);
    }
  }
}

/// Moves a pending decision to `to`, and returns whether this call did.
fn claim(state: &AtomicU8, to: u8) -> bool {
  state
    .compare_exchange(PENDING, to, core::sync::atomic::Ordering::SeqCst, core::sync::atomic::Ordering::SeqCst)
    .is_ok()
}

/// A decision and its time; decisions for the same instant keep their order.
struct Entry {
  at: Instant,
  order: u64,
  state: Arc<AtomicU8>,
  decide: DeadlineDecision,
}

impl PartialEq for Entry {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl Eq for Entry {}

impl PartialOrd for Entry {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Entry {
  fn cmp(&self, other: &Self) -> Ordering {
    (self.at, self.order).cmp(&(other.at, other.order))
  }
}

/// Stops a decision that has not run yet. Cancelling and running exclude
/// each other: once the timer claimed the decision, a cancel returns `false`.
struct TimerCancel {
  state: Arc<AtomicU8>,
}

impl TimerCancel {
  /// Stops the decision if it has not run, and returns whether this call did.
  fn cancel(&self) -> bool {
    claim(&self.state, CANCELLED)
  }
}
