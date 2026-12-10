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

//! Replays the runs of `crates/fraktor-actor/specs/circuit_breaker.qnt`
//! (#1775) against the public `CircuitBreaker`: each action of a run is taken
//! on a real breaker whose timers run on a stepped scheduler, and the breaker
//! observed after it is compared with the model's state. The transition
//! listeners run inline and read the breaker back, so each transition is also
//! a re-entry into the breaker after it released its lock. The spec's bug
//! modes are the negative controls: the replay rejects each of their runs.

mod support {
  mod stepped_scheduler;

  pub(super) use stepped_scheduler::SteppedScheduler;
}

use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

// Links the std execution host the kernel's locks name their callers with.
use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::scheduler::{InlineTaskExecutor, Scheduler, TaskExecutor};
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  CircuitBreaker, CircuitBreakerCall, CircuitBreakerError, CircuitBreakerSettings,
};
use fraktor_actor_port::Clock;
use serde::Deserialize;
use support::SteppedScheduler;

const CALL_TIMEOUT: Duration = Duration::from_secs(100);
const RESET_UNIT: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  Closed,
  Open,
  HalfOpen,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelCall {
  origin: Phase,
  settles: u32,
  alive: bool,
  timer_armed: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelBreaker {
  phase: Phase,
  failure_count: u32,
  reset_timer_armed: bool,
  scheduled_reset_timeout: u64,
  calls: Vec<ModelCall>,
  opens: usize,
  half_opens: usize,
  closes: usize,
  breaker_open_notes: usize,
  success_notes: usize,
  failure_notes: usize,
  timeout_notes: usize,
}

/// The part of the model's state the breaker shows through its public API.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
  phase: Phase,
  failure_count: u32,
  reset_timer_armed: bool,
  scheduled_reset_timeout: u64,
  calls: Vec<ModelCall>,
  opens: usize,
  half_opens: usize,
  closes: usize,
  breaker_open_notes: usize,
  success_notes: usize,
  failure_notes: usize,
  timeout_notes: usize,
}

impl From<&ModelBreaker> for Observed {
  fn from(model: &ModelBreaker) -> Self {
    Self {
      phase: model.phase,
      failure_count: model.failure_count,
      reset_timer_armed: model.reset_timer_armed,
      scheduled_reset_timeout: model.scheduled_reset_timeout,
      calls: model.calls.clone(),
      opens: model.opens,
      half_opens: model.half_opens,
      closes: model.closes,
      breaker_open_notes: model.breaker_open_notes,
      success_notes: model.success_notes,
      failure_notes: model.failure_notes,
      timeout_notes: model.timeout_notes,
    }
  }
}

#[derive(Debug, Deserialize)]
struct Step {
  action: String,
  cb: ModelBreaker,
}

#[derive(Default)]
struct Notes {
  misread: AtomicUsize,
  opens: AtomicUsize,
  half_opens: AtomicUsize,
  closes: AtomicUsize,
  breaker_open: AtomicUsize,
  success: AtomicUsize,
  failure: AtomicUsize,
  timeout: AtomicUsize,
}

type Outcome = Result<(), ()>;

struct DriverCall {
  origin: Phase,
  future: Option<Pin<Box<CircuitBreakerCall<(), ()>>>>,
  outcome: Arc<Mutex<Option<Outcome>>>,
  defined: Arc<AtomicBool>,
  timer: Option<usize>,
  settles: u32,
}

struct Driver {
  scheduler: Arc<SteppedScheduler>,
  breaker: CircuitBreaker,
  /// The breaker as its own listeners reach it; emptied on drop, so the
  /// listeners do not keep their breaker alive.
  slot: Arc<Mutex<Option<CircuitBreaker>>>,
  notes: Arc<Notes>,
  calls: Vec<DriverCall>,
}

impl Drop for Driver {
  fn drop(&mut self) {
    self.slot.lock().unwrap().take();
  }
}

fn phase_of(breaker: &CircuitBreaker) -> Phase {
  match (breaker.is_closed(), breaker.is_open(), breaker.is_half_open()) {
    | (true, false, false) => Phase::Closed,
    | (false, true, false) => Phase::Open,
    | (false, false, true) => Phase::HalfOpen,
    | other => panic!("the breaker is in exactly one state, not {other:?}"),
  }
}

fn poll_once(future: Pin<&mut CircuitBreakerCall<(), ()>>) -> Poll<Result<(), CircuitBreakerError<()>>> {
  future.poll(&mut Context::from_waker(Waker::noop()))
}

fn args(action: &str) -> Vec<&str> {
  let inner = action.split_once('(').map_or("", |(_, rest)| rest.trim_end_matches(')'));
  inner.split(',').map(str::trim).filter(|arg| !arg.is_empty()).collect()
}

impl Driver {
  fn new(action: &str) -> Self {
    let args = args(action);
    let max_failures: u32 = args[0].parse().unwrap();
    let call_timeout = if args[1] == "true" { CALL_TIMEOUT } else { Duration::ZERO };
    let factor: f64 = args[2].parse().unwrap();
    let settings = CircuitBreakerSettings::new(max_failures, call_timeout, RESET_UNIT)
      .with_max_reset_timeout(RESET_UNIT * 5)
      .with_exponential_backoff_factor(factor)
      .unwrap();
    let scheduler = SteppedScheduler::new();
    let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
    let breaker = CircuitBreaker::with_clock(
      Arc::clone(&scheduler) as Arc<dyn Scheduler>,
      executor,
      settings,
      Arc::clone(&scheduler) as Arc<dyn Clock>,
    );
    let notes = Arc::new(Notes::default());
    let slot: Arc<Mutex<Option<CircuitBreaker>>> = Arc::new(Mutex::new(Some(breaker.clone())));
    let counter = |pick: fn(&Notes) -> &AtomicUsize| {
      let notes = Arc::clone(&notes);
      move || {
        pick(&notes).fetch_add(1, Ordering::SeqCst);
      }
    };
    let entered = |phase: Phase, pick: fn(&Notes) -> &AtomicUsize| {
      let notes = Arc::clone(&notes);
      let slot = Arc::clone(&slot);
      move || {
        pick(&notes).fetch_add(1, Ordering::SeqCst);
        let breaker = slot.lock().unwrap().clone();
        if breaker.is_some_and(|breaker| phase_of(&breaker) != phase) {
          notes.misread.fetch_add(1, Ordering::SeqCst);
        }
      }
    };
    let timed = |pick: fn(&Notes) -> &AtomicUsize| {
      let notes = Arc::clone(&notes);
      move |_: Duration| {
        pick(&notes).fetch_add(1, Ordering::SeqCst);
      }
    };
    breaker
      .on_open(entered(Phase::Open, |notes| &notes.opens))
      .on_half_open(entered(Phase::HalfOpen, |notes| &notes.half_opens))
      .on_close(entered(Phase::Closed, |notes| &notes.closes))
      .on_call_breaker_open(counter(|notes| &notes.breaker_open))
      .on_call_success(timed(|notes| &notes.success))
      .on_call_failure(timed(|notes| &notes.failure))
      .on_call_timeout(timed(|notes| &notes.timeout));
    Self { scheduler, breaker, slot, notes, calls: Vec::new() }
  }

  fn phase(&self) -> Phase {
    phase_of(&self.breaker)
  }

  fn reset_timers(&self) -> Vec<(usize, Duration)> {
    self.scheduler.scheduled().into_iter().filter(|(_, delay)| *delay != CALL_TIMEOUT).collect()
  }

  fn invoke(&mut self) {
    let origin = self.phase();
    let outcome: Arc<Mutex<Option<Outcome>>> = Arc::default();
    let defined = Arc::new(AtomicBool::new(false));
    let before = self.scheduler.scheduled().len();
    let body = {
      let outcome = Arc::clone(&outcome);
      move || poll_fn(move |_| outcome.lock().unwrap().take().map_or(Poll::Pending, Poll::Ready))
    };
    let verdict = {
      let defined = Arc::clone(&defined);
      move |_: &Result<(), CircuitBreakerError<()>>| defined.load(Ordering::SeqCst)
    };
    let mut future = Box::pin(self.breaker.call_with_circuit_breaker_defining_failure(body, verdict));
    match poll_once(future.as_mut()) {
      | Poll::Ready(Err(CircuitBreakerError::Open(_))) => {},
      | Poll::Ready(other) => panic!("an admitted call whose body waits ended with {other:?}"),
      | Poll::Pending => {
        let timer = self.scheduler.scheduled().get(before).map(|(id, _)| *id);
        self.calls.push(DriverCall { origin, future: Some(future), outcome, defined, timer, settles: 0 });
      },
    }
  }

  fn complete(&mut self, index: usize, is_err: bool, defined: bool) {
    let timed_out = self.calls[index].settles > 0;
    let call = &mut self.calls[index];
    call.defined.store(defined, Ordering::SeqCst);
    *call.outcome.lock().unwrap() = Some(if is_err { Err(()) } else { Ok(()) });
    let future = call.future.as_mut().expect("a live call");
    assert!(poll_once(future.as_mut()).is_ready(), "a completed body ends its call");
    if !timed_out {
      call.settles += 1;
    }
  }

  fn time_out(&mut self, index: usize, defined: bool) {
    let call = &mut self.calls[index];
    call.defined.store(defined, Ordering::SeqCst);
    let timer = call.timer.expect("a call with a call timer");
    assert!(self.scheduler.is_pending(timer), "the call timer still waits");
    self.scheduler.advance_to(timer);
    self.calls[index].settles += 1;
  }

  fn apply(&mut self, action: &str) {
    let name = action.split_once('(').map_or(action, |(name, _)| name);
    let args = args(action);
    match name {
      | "invoke" => self.invoke(),
      | "complete" => self.complete(args[0].parse().unwrap(), args[1] == "true", args[2] == "true"),
      | "timeout" => self.time_out(args[0].parse().unwrap(), args[1] == "true"),
      | "dropCall" => self.calls[args[0].parse::<usize>().unwrap()].future = None,
      | "resetTimerFires" => {
        let pending = self.reset_timers().into_iter().find(|(id, _)| self.scheduler.is_pending(*id));
        let (id, _) = pending.expect("a pending reset timer");
        self.scheduler.advance_to(id);
        assert!(!self.scheduler.is_pending(id), "the reset timer ran when its time came");
      },
      | "manualSucceed" => self.breaker.succeed(),
      | "manualFail" => self.breaker.fail(),
      | other => panic!("unknown action {other}"),
    }
  }

  fn observe(&self) -> Observed {
    let reset_timers = self.reset_timers();
    Observed {
      phase: self.phase(),
      failure_count: self.breaker.current_failure_count(),
      reset_timer_armed: reset_timers.iter().any(|(id, _)| self.scheduler.is_pending(*id)),
      scheduled_reset_timeout: reset_timers.last().map_or(0, |(_, delay)| delay.as_secs()),
      calls: self
        .calls
        .iter()
        .map(|call| ModelCall {
          origin: call.origin,
          settles: call.settles,
          alive: call.future.is_some(),
          timer_armed: call.timer.is_some_and(|id| self.scheduler.is_pending(id)),
        })
        .collect(),
      opens: self.notes.opens.load(Ordering::SeqCst),
      half_opens: self.notes.half_opens.load(Ordering::SeqCst),
      closes: self.notes.closes.load(Ordering::SeqCst),
      breaker_open_notes: self.notes.breaker_open.load(Ordering::SeqCst),
      success_notes: self.notes.success.load(Ordering::SeqCst),
      failure_notes: self.notes.failure.load(Ordering::SeqCst),
      timeout_notes: self.notes.timeout.load(Ordering::SeqCst),
    }
  }
}

fn replay(steps: &[Step]) -> Result<(), String> {
  let first = steps.first().ok_or("an empty run")?;
  let mut driver = Driver::new(&first.action);
  for (index, step) in steps.iter().enumerate() {
    if !step.action.starts_with("initWith") {
      driver.apply(&step.action);
    }
    if driver.notes.misread.load(Ordering::SeqCst) > 0 {
      return Err(format!("step {index} ({}): a transition listener read another state back", step.action));
    }
    let expected = Observed::from(&step.cb);
    let observed = driver.observe();
    if observed != expected {
      return Err(format!("step {index} ({}): model {expected:?}, breaker {observed:?}", step.action));
    }
  }
  Ok(())
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  trips_at_max_failures_test: Vec<Step>,
  success_resets_count_test: Vec<Step>,
  defined_verdict_test: Vec<Step>,
  zero_call_timeout_ignores_definition_test: Vec<Step>,
  half_open_single_probe_test: Vec<Step>,
  half_open_probe_failure_reopens_test: Vec<Step>,
  call_timeout_counts_failure_test: Vec<Step>,
  stale_closed_failure_while_open_test: Vec<Step>,
  dropped_probe_times_out_test: Vec<Step>,
  stale_probe_closes_later_epoch_test: Vec<Step>,
  backoff_grows_below_max_test: Vec<Step>,
  bug_probe_twice_test: Vec<Step>,
  bug_keep_count_on_close_test: Vec<Step>,
  bug_double_settle_test: Vec<Step>,
  bug_drop_cancels_timer_test: Vec<Step>,
}

fn load(text: &str) -> Traces {
  itf::from_str(text).expect("decode the circuit breaker traces")
}

#[test]
fn circuit_breaker_matches_quint_spec() {
  let traces = load(include_str!("circuit_breaker_traces.json"));
  let runs = [
    ("tripsAtMaxFailuresTest", &traces.trips_at_max_failures_test),
    ("successResetsCountTest", &traces.success_resets_count_test),
    ("definedVerdictTest", &traces.defined_verdict_test),
    ("zeroCallTimeoutIgnoresDefinitionTest", &traces.zero_call_timeout_ignores_definition_test),
    ("halfOpenSingleProbeTest", &traces.half_open_single_probe_test),
    ("halfOpenProbeFailureReopensTest", &traces.half_open_probe_failure_reopens_test),
    ("callTimeoutCountsFailureTest", &traces.call_timeout_counts_failure_test),
    ("staleClosedFailureWhileOpenTest", &traces.stale_closed_failure_while_open_test),
    ("droppedProbeTimesOutTest", &traces.dropped_probe_times_out_test),
    ("staleProbeClosesLaterEpochTest", &traces.stale_probe_closes_later_epoch_test),
    ("backoffGrowsBelowMaxTest", &traces.backoff_grows_below_max_test),
  ];
  for (name, steps) in runs {
    assert!(!steps.is_empty(), "{name} has steps");
    replay(steps).unwrap_or_else(|error| panic!("{name}: {error}"));
  }
}

#[test]
fn circuit_breaker_rejects_broken_mutants() {
  let mutants = [
    (
      "probe_twice",
      "step 4 (invoke)",
      load(include_str!("circuit_breaker_probe_twice_traces.json")).bug_probe_twice_test,
    ),
    (
      "keep_count_on_close",
      "step 4 (complete(0, false, false))",
      load(include_str!("circuit_breaker_keep_count_on_close_traces.json")).bug_keep_count_on_close_test,
    ),
    (
      "double_settle",
      "step 3 (complete(0, true, true))",
      load(include_str!("circuit_breaker_double_settle_traces.json")).bug_double_settle_test,
    ),
    (
      "drop_cancels_timer",
      "step 4 (dropCall(0))",
      load(include_str!("circuit_breaker_drop_cancels_timer_traces.json")).bug_drop_cancels_timer_test,
    ),
  ];
  for (name, expected_step, steps) in mutants {
    assert!(!steps.is_empty(), "{name} has steps");
    let difference = replay(&steps).expect_err("the breaker must reject the mutant");
    let (step, _) = difference.split_once(": model ").unwrap_or_else(|| panic!("{name}: {difference}"));
    assert_eq!(step, expected_step, "{name}: {difference}");
  }
}
