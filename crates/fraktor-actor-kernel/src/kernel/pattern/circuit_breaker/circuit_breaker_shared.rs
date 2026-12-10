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

//! The state a circuit breaker shares with its timers.

use alloc::boxed::Box;
use alloc::format;
use alloc::vec::Vec;
use core::time::Duration;

use fraktor_actor_kernel_domain::pattern::{CircuitBreakerMachine, CircuitBreakerPhase, ResetTimeoutBackoff};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::Clock;

use super::{
  CallListener, CircuitBreakerListeners, CircuitBreakerOpenException, CircuitBreakerSettings, TransitionListener,
};
use crate::kernel::actor::scheduler::{
  Cancellable, FnSchedulerTask, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::execution_host::{random_u64, wait_time};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};

struct BreakerState {
  machine: CircuitBreakerMachine,
  backoff: ResetTimeoutBackoff,
  opened_at: Duration,
}

/// A step of the state machine, applied under the state lock.
#[derive(Clone, Copy)]
enum Step {
  Succeeded(CircuitBreakerPhase),
  Failed(CircuitBreakerPhase),
  SucceedCurrent,
  FailCurrent,
  ResetTimeoutElapsed,
}

/// What a transition leaves to do once the state lock is released.
#[derive(Clone, Copy)]
struct Entered {
  phase: CircuitBreakerPhase,
  reset_delay: Duration,
}

/// The state, listeners and timers of one circuit breaker.
///
/// The timers keep only a weak reference, so a breaker that nobody holds is
/// dropped even while its reset or call timer waits. Listeners and the
/// scheduler run after the state lock is released, so a listener may call
/// back into the breaker.
pub(crate) struct CircuitBreakerShared {
  settings: CircuitBreakerSettings,
  scheduler: Arc<dyn Scheduler>,
  executor: Arc<dyn TaskExecutor>,
  clock: Option<Arc<dyn Clock>>,
  state: LockCell<BreakerState>,
  listeners: LockCell<CircuitBreakerListeners>,
}

impl CircuitBreakerShared {
  pub(crate) fn new(
    settings: CircuitBreakerSettings,
    scheduler: Arc<dyn Scheduler>,
    executor: Arc<dyn TaskExecutor>,
    clock: Option<Arc<dyn Clock>>,
  ) -> Self {
    let state = BreakerState {
      machine: CircuitBreakerMachine::new(settings.max_failures()),
      backoff: ResetTimeoutBackoff::new(settings.reset_timeout(), settings.max_reset_timeout()),
      opened_at: Duration::ZERO,
    };
    Self {
      settings,
      scheduler,
      executor,
      clock,
      state: LockCell::new(SpinLockFactory.new_lock(), "CircuitBreaker::state", state),
      listeners: LockCell::new(
        SpinLockFactory.new_lock(),
        "CircuitBreaker::listeners",
        CircuitBreakerListeners::default(),
      ),
    }
  }

  pub(crate) const fn settings(&self) -> &CircuitBreakerSettings {
    &self.settings
  }

  pub(crate) fn scheduler(&self) -> Arc<dyn Scheduler> {
    Arc::clone(&self.scheduler)
  }

  pub(crate) fn executor(&self) -> Arc<dyn TaskExecutor> {
    Arc::clone(&self.executor)
  }

  pub(crate) fn clock(&self) -> Option<Arc<dyn Clock>> {
    self.clock.clone()
  }

  /// Reads the breaker's clock, the execution host's wait clock when none is
  /// installed (Pekko's `System.nanoTime`).
  pub(crate) fn now(&self) -> Duration {
    match self.clock.as_ref() {
      | Some(clock) => clock.monotonic(),
      | None => wait_time().unwrap_or(Duration::ZERO),
    }
  }

  pub(crate) fn phase(&self) -> CircuitBreakerPhase {
    self.state.with(|state| state.machine.phase())
  }

  pub(crate) fn failure_count(&self) -> u32 {
    self.state.with(|state| state.machine.failure_count())
  }

  /// Admits a call made now and returns the state it runs through, or the
  /// refusal: an open breaker reports the time left before its reset, a
  /// half-open one zero (`CircuitBreaker.scala:966-974`, `:1015-1018`).
  pub(crate) fn admit(&self) -> Result<CircuitBreakerPhase, CircuitBreakerOpenException> {
    let now = self.now();
    let admission = self.state.with(|state| {
      let origin = state.machine.phase();
      if state.machine.admit() {
        Ok(origin)
      } else if origin == CircuitBreakerPhase::Open {
        Err(state.backoff.remaining(now.saturating_sub(state.opened_at)))
      } else {
        Err(Duration::ZERO)
      }
    });
    admission.map_err(|remaining| {
      self.notify_breaker_open();
      CircuitBreakerOpenException::new(remaining)
    })
  }

  /// Applies the success of a call admitted in `origin`.
  pub(crate) fn call_succeeded(self: &Arc<Self>, origin: CircuitBreakerPhase) {
    self.apply(Step::Succeeded(origin));
  }

  /// Applies the failure of a call admitted in `origin`.
  pub(crate) fn call_failed(self: &Arc<Self>, origin: CircuitBreakerPhase) {
    self.apply(Step::Failed(origin));
  }

  /// Pekko's `succeed()`: a success of the current state.
  pub(crate) fn succeed(self: &Arc<Self>) {
    self.apply(Step::SucceedCurrent);
  }

  /// Pekko's `fail()`: a failure of the current state.
  pub(crate) fn fail(self: &Arc<Self>) {
    self.apply(Step::FailCurrent);
  }

  fn attempt_reset(self: &Arc<Self>) {
    self.apply(Step::ResetTimeoutElapsed);
  }

  fn apply(self: &Arc<Self>, step: Step) {
    let now = self.now();
    let draw = self.backoff_draw();
    let settings = self.settings;
    let entered = self.state.with(|state| {
      let phase = match step {
        | Step::Succeeded(origin) => state.machine.call_succeeded(origin),
        | Step::Failed(origin) => state.machine.call_failed(origin),
        | Step::SucceedCurrent => {
          let current = state.machine.phase();
          state.machine.call_succeeded(current)
        },
        | Step::FailCurrent => {
          let current = state.machine.phase();
          state.machine.call_failed(current)
        },
        | Step::ResetTimeoutElapsed => state.machine.reset_timeout_elapsed(),
      }?;
      let reset_delay = state.backoff.current();
      match phase {
        | CircuitBreakerPhase::Closed => state.backoff.reset(),
        | CircuitBreakerPhase::Open => {
          state.opened_at = now;
          state.backoff.advance(settings.backoff_candidate(reset_delay, draw));
        },
        | CircuitBreakerPhase::HalfOpen => {},
      }
      Some(Entered { phase, reset_delay })
    });
    if let Some(entered) = entered {
      if entered.phase == CircuitBreakerPhase::Open {
        self.schedule_reset(entered.reset_delay);
      }
      self.notify_transition(entered.phase);
    }
  }

  /// A number from 0 (inclusive) to 1 (exclusive) for the random part of the
  /// backoff, drawn only when the random factor uses it.
  fn backoff_draw(&self) -> f64 {
    if self.settings.random_factor() == 0.0 {
      return 0.0;
    }
    const MANTISSA: u32 = 53;
    (random_u64() >> (64 - MANTISSA)) as f64 / (1_u64 << MANTISSA) as f64
  }

  fn schedule_reset(self: &Arc<Self>, delay: Duration) {
    let breaker = Arc::downgrade(self);
    let task = FnSchedulerTask::new(move || {
      if let Some(breaker) = breaker.upgrade() {
        breaker.attempt_reset();
      }
    });
    let scheduled =
      self.scheduler.schedule_once(delay, Arc::from(Box::new(task) as Box<dyn SchedulerTask>), self.executor());
    if let Err(error) = scheduled {
      self.report_unscheduled("reset", &error);
    }
  }

  /// Schedules `task` on the scheduler for the call timeout, running it on
  /// the scheduler's own thread as Pekko's `parasitic` context does.
  pub(crate) fn schedule_call_timeout(
    &self,
    task: Box<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Option<Arc<dyn Cancellable>> {
    match self.scheduler.schedule_once(self.settings.call_timeout(), Arc::from(task), executor) {
      | Ok(cancellable) => Some(cancellable),
      | Err(error) => {
        self.report_unscheduled("call timeout", &error);
        None
      },
    }
  }

  fn report_unscheduled(&self, timer: &str, error: &ScheduleError) {
    self.executor.report_failure(Some(&format!("circuit breaker could not schedule its {timer} timer: {error:?}")));
  }

  pub(crate) fn add_transition_listener(&self, phase: CircuitBreakerPhase, listener: TransitionListener) {
    self.listeners.with(|listeners| listeners.add_transition(phase, listener));
  }

  pub(crate) fn add_breaker_open_listener(&self, listener: TransitionListener) {
    self.listeners.with(|listeners| listeners.add_breaker_open(listener));
  }

  pub(crate) fn add_call_success_listener(&self, listener: CallListener) {
    self.listeners.with(|listeners| listeners.add_call_success(listener));
  }

  pub(crate) fn add_call_failure_listener(&self, listener: CallListener) {
    self.listeners.with(|listeners| listeners.add_call_failure(listener));
  }

  pub(crate) fn add_call_timeout_listener(&self, listener: CallListener) {
    self.listeners.with(|listeners| listeners.add_call_timeout(listener));
  }

  fn notify_transition(&self, phase: CircuitBreakerPhase) {
    let listeners = self.listeners.with(|listeners| listeners.transition(phase));
    self.run_listeners(listeners);
  }

  fn notify_breaker_open(&self) {
    let listeners = self.listeners.with(|listeners| listeners.breaker_open());
    self.run_listeners(listeners);
  }

  fn run_listeners(&self, listeners: Vec<TransitionListener>) {
    for listener in listeners {
      self.executor.execute(Box::new(move || listener()));
    }
  }

  pub(crate) fn notify_call_success(&self, start: Duration) {
    let listeners = self.listeners.with(|listeners| listeners.call_success());
    self.run_call_listeners(listeners, start);
  }

  pub(crate) fn notify_call_failure(&self, start: Duration) {
    let listeners = self.listeners.with(|listeners| listeners.call_failure());
    self.run_call_listeners(listeners, start);
  }

  pub(crate) fn notify_call_timeout(&self, start: Duration) {
    let listeners = self.listeners.with(|listeners| listeners.call_timeout());
    self.run_call_listeners(listeners, start);
  }

  fn run_call_listeners(&self, listeners: Vec<CallListener>, start: Duration) {
    if listeners.is_empty() {
      return;
    }
    let elapsed = self.now().saturating_sub(start);
    for listener in listeners {
      self.executor.execute(Box::new(move || listener(elapsed)));
    }
  }
}
