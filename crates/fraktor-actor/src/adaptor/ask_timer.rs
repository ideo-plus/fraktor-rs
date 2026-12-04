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

//! The real-time timer an `ask` keeps its deadline with, and the threads that
//! deliver what a deadline ends, on the standard library (#948, plan C').
//!
//! Pekko keeps an ask's deadline on a scheduler that runs on its own thread in
//! real time (`AskSupport.scala:725-742`), so a watcher of the ask's temporary
//! reply handle gets its notice at the deadline whether or not anyone drives
//! the system. This timer does the same without the kernel's scheduler: it
//! reads `Instant`, never a boundary's clock, and its job only decides; the
//! notices, which may call user code, go to the delivery threads, so a watcher
//! that blocks does not delay another ask's deadline.

use alloc::boxed::Box;
use alloc::collections::BinaryHeap;
use alloc::string::String;
use alloc::sync::Arc;
use core::cmp::{Ordering, Reverse};
use core::sync::atomic::{AtomicU64, AtomicU8};
use core::time::Duration;
use std::sync::{mpsc, Condvar, Mutex, MutexGuard, OnceLock};
use std::time::Instant;

#[cfg(test)]
#[path = "ask_timer_test.rs"]
mod tests;

/// A job the timer or a delivery thread runs once.
pub(crate) type Job = Box<dyn FnOnce() + Send>;

/// A job that neither ran nor was cancelled yet.
const PENDING: u8 = 0;
/// A job that `cancel` stopped before it ran.
const CANCELLED: u8 = 1;
/// A job the timer claimed and ran.
const RAN: u8 = 2;

/// How many threads deliver notices, so that one blocked watcher leaves
/// another delivery free.
const DELIVERY_THREADS: usize = 2;

/// Runs `job` once, `delay` from now in real time, on the timer's thread, and
/// returns what stops it. It has the shape of the ask protocol's
/// `AskTimer::schedule_after`; this timer always keeps the deadline.
pub(crate) fn schedule_after(delay: Duration, job: Job) -> Option<Job> {
  let handle = schedule(delay, job);
  Some(Box::new(move || {
    handle.cancel();
  }))
}

/// Runs `job` on a delivery thread. It has the shape of the ask protocol's
/// `AskTimer::run_detached`; this timer always has a delivery thread.
pub(crate) fn run_detached(job: Job) -> Result<(), Job> {
  deliver(job);
  Ok(())
}

/// Runs `job` once, `delay` from now in real time, on the timer's thread, and
/// returns what stops it if it has not run. A delay too long for `Instant`
/// never comes.
fn schedule(delay: Duration, job: Job) -> TimerCancel {
  let state = Arc::new(AtomicU8::new(PENDING));
  if let Some(at) = Instant::now().checked_add(delay) {
    timer().push(at, Arc::clone(&state), job);
  }
  TimerCancel { state }
}

/// Runs `job` soon on a delivery thread, where it may call user code.
fn deliver(job: Job) {
  static DELIVERY: OnceLock<mpsc::Sender<Job>> = OnceLock::new();
  let sender = DELIVERY.get_or_init(|| {
    let (sender, receiver) = mpsc::channel::<Job>();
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

/// The jobs waiting for their time, earliest first.
struct Timer {
  queue: Mutex<BinaryHeap<Reverse<Entry>>>,
  next: AtomicU64,
  arrival: Condvar,
}

impl Timer {
  fn push(&self, at: Instant, state: Arc<AtomicU8>, job: Job) {
    let order = self.next.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
    lock(&self.queue).push(Reverse(Entry { at, order, state, job }));
    self.arrival.notify_one();
  }

  /// Sleeps until the earliest job is due and runs it, without holding the
  /// queue, so a job may schedule the next one.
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
      // Claiming the job and `cancel` race on one transition from pending,
      // so exactly one of them wins: a cancel that returns `true` stops the
      // job, and a job that runs makes a later cancel return `false`.
      if claim(&due.state, RAN) {
        drop(std::panic::catch_unwind(std::panic::AssertUnwindSafe(due.job)));
      }
      queue = lock(&self.queue);
    }
  }
}

/// Moves a pending job to `to`, and returns whether this call did.
fn claim(state: &AtomicU8, to: u8) -> bool {
  state
    .compare_exchange(PENDING, to, core::sync::atomic::Ordering::SeqCst, core::sync::atomic::Ordering::SeqCst)
    .is_ok()
}

/// A job and its time; jobs for the same instant keep their order.
struct Entry {
  at: Instant,
  order: u64,
  state: Arc<AtomicU8>,
  job: Job,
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

/// Stops a job that has not run yet. Cancelling and running exclude each
/// other: once the timer claimed the job, a cancel returns `false`.
struct TimerCancel {
  state: Arc<AtomicU8>,
}

impl TimerCancel {
  /// Stops the job if it has not run, and returns whether this call did.
  fn cancel(&self) -> bool {
    claim(&self.state, CANCELLED)
  }
}
