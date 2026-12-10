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

//! A scheduler that runs its tasks only when the test moves its clock.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_port::Clock;

struct Flag(AtomicBool);

impl Cancellable for Flag {
  fn cancel(&self) -> bool {
    !self.0.swap(true, Ordering::AcqRel)
  }

  fn is_cancelled(&self) -> bool {
    self.0.load(Ordering::Acquire)
  }
}

struct Entry {
  id: usize,
  delay: Duration,
  deadline: Duration,
  task: Arc<dyn SchedulerTask>,
  cancel: Arc<Flag>,
  fired: bool,
}

#[derive(Default)]
struct State {
  now: Duration,
  entries: Vec<Entry>,
}

/// A one-shot scheduler and clock for tests: `advance` moves the clock and
/// runs the tasks that came due, in deadline order, outside its lock.
#[derive(Default)]
pub struct SteppedScheduler {
  state: Mutex<State>,
}

impl SteppedScheduler {
  pub fn new() -> Arc<Self> {
    Arc::new(Self::default())
  }

  /// Moves the clock by `amount` and runs every task that comes due.
  pub fn advance(&self, amount: Duration) {
    let target = self.state.lock().unwrap().now + amount;
    loop {
      let next = {
        let mut state = self.state.lock().unwrap();
        let due = state
          .entries
          .iter_mut()
          .filter(|entry| !entry.fired && !entry.cancel.is_cancelled() && entry.deadline <= target)
          .min_by_key(|entry| (entry.deadline, entry.id));
        match due {
          | Some(entry) => {
            entry.fired = true;
            let deadline = entry.deadline;
            let task = Arc::clone(&entry.task);
            state.now = state.now.max(deadline);
            Some(task)
          },
          | None => {
            state.now = target;
            None
          },
        }
      };
      match next {
        | Some(task) => task.run(),
        | None => return,
      }
    }
  }

  /// Moves the clock to the deadline of task `id`, running every task due by then.
  pub fn advance_to(&self, id: usize) {
    let wait = {
      let state = self.state.lock().unwrap();
      let entry = state.entries.iter().find(|entry| entry.id == id).expect("a scheduled task");
      entry.deadline.saturating_sub(state.now)
    };
    self.advance(wait);
  }

  /// The ids and delays of the tasks scheduled so far, in order.
  pub fn scheduled(&self) -> Vec<(usize, Duration)> {
    self.state.lock().unwrap().entries.iter().map(|entry| (entry.id, entry.delay)).collect()
  }

  /// Whether task `id` still waits: neither run nor cancelled.
  pub fn is_pending(&self, id: usize) -> bool {
    let state = self.state.lock().unwrap();
    state.entries.iter().any(|entry| entry.id == id && !entry.fired && !entry.cancel.is_cancelled())
  }
}

impl Clock for SteppedScheduler {
  fn monotonic(&self) -> Duration {
    self.state.lock().unwrap().now
  }
}

impl Scheduler for SteppedScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let mut state = self.state.lock().unwrap();
    let cancel = Arc::new(Flag(AtomicBool::new(false)));
    let id = state.entries.len();
    let deadline = state.now + delay;
    state.entries.push(Entry { id, delay, deadline, task, cancel: Arc::clone(&cancel), fired: false });
    Ok(cancel)
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod("the circuit breaker schedules one-shot tasks only".into()))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod("the circuit breaker schedules one-shot tasks only".into()))
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}
