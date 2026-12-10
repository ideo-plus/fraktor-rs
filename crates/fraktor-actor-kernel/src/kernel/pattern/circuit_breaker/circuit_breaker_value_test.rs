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

use alloc::string::String;
use alloc::vec::Vec;
use core::future::{pending, Future};
use core::mem;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;

use fraktor_actor_port::Clock;
use portable_atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use spin::Mutex;

use super::CircuitBreaker;
use crate::kernel::actor::scheduler::{
  Cancellable, InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::pattern::circuit_breaker::{
  CircuitBreakerError, CircuitBreakerSettings, CircuitBreakerSettingsError, CircuitBreakerShared,
};
use crate::kernel::sync::{Arc, Weak};

struct Flag(AtomicBool);

impl Cancellable for Flag {
  fn cancel(&self) -> bool {
    !self.0.swap(true, Ordering::AcqRel)
  }

  fn is_cancelled(&self) -> bool {
    self.0.load(Ordering::Acquire)
  }
}

struct Recorded {
  delay: Duration,
  task: Arc<dyn SchedulerTask>,
  cancel: Arc<Flag>,
}

/// Keeps every one-shot task until the test runs or drops it.
#[derive(Default)]
struct RecordingScheduler {
  tasks: Mutex<Vec<Recorded>>,
}

impl RecordingScheduler {
  fn delays(&self) -> Vec<Duration> {
    self.tasks.lock().iter().map(|recorded| recorded.delay).collect()
  }

  fn run(&self, index: usize) {
    let task = Arc::clone(&self.tasks.lock()[index].task);
    task.run();
  }

  fn is_cancelled(&self, index: usize) -> bool {
    self.tasks.lock()[index].cancel.is_cancelled()
  }

  fn clear(&self) {
    let tasks = mem::take(&mut *self.tasks.lock());
    drop(tasks);
  }
}

impl Scheduler for RecordingScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let cancel = Arc::new(Flag(AtomicBool::new(false)));
    self.tasks.lock().push(Recorded { delay, task, cancel: Arc::clone(&cancel) });
    Ok(cancel)
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod(String::from("one-shot only")))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod(String::from("one-shot only")))
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}

#[derive(Default)]
struct ManualClock(AtomicU64);

impl ManualClock {
  fn set(&self, at: Duration) {
    self.0.store(u64::try_from(at.as_nanos()).expect("a short test"), Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

struct Fixture {
  scheduler: Arc<RecordingScheduler>,
  clock: Arc<ManualClock>,
  breaker: CircuitBreaker,
}

fn fixture(settings: CircuitBreakerSettings) -> Fixture {
  let scheduler = Arc::new(RecordingScheduler::default());
  let clock = Arc::new(ManualClock::default());
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let breaker = CircuitBreaker::with_clock(
    Arc::clone(&scheduler) as Arc<dyn Scheduler>,
    executor,
    settings,
    Arc::clone(&clock) as Arc<dyn Clock>,
  );
  Fixture { scheduler, clock, breaker }
}

fn untimed(max_failures: u32) -> CircuitBreakerSettings {
  CircuitBreakerSettings::new(max_failures, Duration::ZERO, Duration::from_secs(10))
}

fn timed(max_failures: u32) -> CircuitBreakerSettings {
  CircuitBreakerSettings::new(max_failures, Duration::from_secs(1), Duration::from_secs(10))
}

fn handle(shared: &Weak<CircuitBreakerShared>) -> CircuitBreaker {
  CircuitBreaker { shared: shared.upgrade().expect("a live breaker") }
}

#[test]
fn dropping_the_breaker_releases_it_while_its_reset_timer_waits() {
  let Fixture { scheduler, breaker, .. } = fixture(untimed(1));
  breaker.fail();
  assert!(breaker.is_open());
  assert_eq!(scheduler.delays(), [Duration::from_secs(10)]);
  let shared = Arc::downgrade(&breaker.shared);

  drop(breaker);

  assert!(shared.upgrade().is_none(), "the reset timer keeps only a weak reference");
  scheduler.run(0);
}

#[test]
fn dropping_the_breaker_and_its_call_releases_them_while_the_call_timer_waits() {
  let Fixture { scheduler, breaker, .. } = fixture(timed(1));
  let call = breaker.call_with_circuit_breaker(pending::<Result<(), ()>>);
  let shared = Arc::downgrade(&breaker.shared);

  drop(breaker);
  assert!(shared.upgrade().is_some(), "the running call holds its breaker");
  drop(call);

  assert!(shared.upgrade().is_none(), "the call timer keeps only a weak reference");
  scheduler.run(0);
}

#[test]
fn listeners_call_back_into_the_breaker() {
  let Fixture { scheduler, breaker, .. } = fixture(untimed(1));
  let shared = Arc::downgrade(&breaker.shared);
  let seen: Arc<Mutex<Vec<(bool, u32)>>> = Arc::default();
  breaker.on_open({
    let shared = shared.clone();
    let seen = Arc::clone(&seen);
    move || {
      let breaker = handle(&shared);
      seen.lock().push((breaker.is_open(), breaker.current_failure_count()));
      breaker.succeed();
    }
  });
  breaker.on_half_open({
    let shared = shared.clone();
    move || {
      let probe = handle(&shared).call_with_sync_circuit_breaker(|| Ok::<_, ()>(7));
      assert_eq!(probe, Ok(7), "a half-open listener's own call is the probe");
    }
  });

  breaker.fail();
  assert_eq!(*seen.lock(), [(true, 1)]);
  assert!(breaker.is_open(), "succeed() is ignored while open");

  scheduler.run(0);
  assert!(breaker.is_closed(), "the probe made by the half-open listener closed the breaker");
}

struct CallsBackOnDrop {
  breaker: Weak<CircuitBreakerShared>,
  drops: Arc<AtomicUsize>,
}

impl Drop for CallsBackOnDrop {
  fn drop(&mut self) {
    if let Some(shared) = self.breaker.upgrade() {
      let breaker = CircuitBreaker { shared };
      let _closed = breaker.is_closed();
      breaker.fail();
    }
    self.drops.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn a_failure_judgment_that_calls_back_on_drop_is_dropped_outside_the_lock() {
  let Fixture { scheduler, breaker, .. } = fixture(timed(5));
  let drops = Arc::new(AtomicUsize::new(0));
  let guard = CallsBackOnDrop { breaker: Arc::downgrade(&breaker.shared), drops: Arc::clone(&drops) };
  let define = move |result: &Result<u8, CircuitBreakerError<()>>| {
    let _held = &guard;
    result.is_err()
  };

  assert_eq!(breaker.call_with_sync_circuit_breaker_defining_failure(|| Ok(1), define), Ok(1));
  assert!(scheduler.is_cancelled(0), "the body's completion cancels the call timer");
  assert_eq!(drops.load(Ordering::SeqCst), 0, "the cancelled timer task still holds the judgment");

  scheduler.clear();
  assert_eq!(drops.load(Ordering::SeqCst), 1);
  assert_eq!(breaker.current_failure_count(), 1, "the judgment's drop called back into the breaker");
}

#[test]
fn a_body_that_outlives_its_call_timeout_ends_with_the_timeout() {
  let Fixture { scheduler, breaker, .. } = fixture(timed(1));
  let mut call = pin!(breaker.call_with_circuit_breaker(pending::<Result<(), ()>>));
  let mut context = Context::from_waker(Waker::noop());
  assert!(call.as_mut().poll(&mut context).is_pending());

  scheduler.run(0);

  assert!(breaker.is_open(), "the timer counted the timeout as the failure that trips");
  match call.as_mut().poll(&mut context) {
    | Poll::Ready(Err(error)) => assert!(error.is_timeout()),
    | other => panic!("expected the call timeout, got {other:?}"),
  }
}

#[test]
fn an_open_breaker_reports_the_time_left_on_its_backed_off_reset_timeout() {
  let settings =
    untimed(1).with_max_reset_timeout(Duration::from_secs(60)).with_exponential_backoff_factor(2.0).unwrap();
  let Fixture { scheduler, clock, breaker } = fixture(settings);
  breaker.fail();
  clock.set(Duration::from_secs(3));

  let refused = breaker.call_with_sync_circuit_breaker(|| Ok::<_, ()>(()));
  let open = refused.unwrap_err();
  assert_eq!(
    open.as_open().map(|open| open.remaining_duration()),
    Some(Duration::from_secs(17)),
    "Pekko's remainingDuration reads the timeout already moved for the next opening"
  );
  assert_eq!(scheduler.delays(), [Duration::from_secs(10)], "the reset waits the timeout it opened with");
}

#[test]
fn a_half_open_breaker_refuses_with_no_time_left() {
  let Fixture { scheduler, breaker, .. } = fixture(untimed(1));
  breaker.fail();
  scheduler.run(0);
  let _probe = pin!(breaker.call_with_circuit_breaker(pending::<Result<(), ()>>));

  let refused = breaker.call_with_sync_circuit_breaker(|| Ok::<_, ()>(()));
  assert_eq!(refused.unwrap_err().as_open().map(|open| open.remaining_duration()), Some(Duration::ZERO));
}

#[test]
fn settings_reject_what_pekko_requires_against() {
  let settings = untimed(1);
  assert_eq!(settings.with_exponential_backoff_factor(0.5), Err(CircuitBreakerSettingsError::BackoffFactorBelowOne));
  assert_eq!(
    settings.with_exponential_backoff_factor(f64::NAN),
    Err(CircuitBreakerSettingsError::BackoffFactorBelowOne)
  );
  assert_eq!(settings.with_random_factor(1.5), Err(CircuitBreakerSettingsError::RandomFactorOutOfRange));
  assert_eq!(settings.with_random_factor(-0.1), Err(CircuitBreakerSettingsError::RandomFactorOutOfRange));
  assert_eq!(settings.with_random_factor(f64::NAN), Err(CircuitBreakerSettingsError::RandomFactorOutOfRange));
  assert!(settings.with_random_factor(1.0).is_ok());
}

#[test]
fn backed_off_breakers_are_fresh_breakers_without_listeners() {
  let Fixture { breaker, .. } = fixture(untimed(1));
  let opened = Arc::new(AtomicUsize::new(0));
  breaker.on_open({
    let opened = Arc::clone(&opened);
    move || {
      opened.fetch_add(1, Ordering::SeqCst);
    }
  });
  breaker.fail();

  let backed_off = breaker.with_exponential_backoff(Duration::from_secs(60));
  assert!(backed_off.is_closed());
  assert_eq!(backed_off.settings().exponential_backoff_factor(), 2.0);
  backed_off.fail();
  assert_eq!(opened.load(Ordering::SeqCst), 1, "the new breaker does not share the listeners");
  assert!(breaker.with_random_factor(2.0).is_err());
}
