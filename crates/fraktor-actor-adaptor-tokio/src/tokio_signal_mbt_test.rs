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

//! Model-based replay tests for [`TokioSignal`](crate::TokioSignal) against
//! `crates/fraktor-actor/specs/tokio_signal.qnt`.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{mpsc, Arc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use fraktor_actor_port::WakeSignal;
use serde::Deserialize;
use tokio::sync::futures::Notified;

use crate::wait::{block_until, deadline_after};
use crate::TokioSignal;

const PARK_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
const TIMEOUT_RECHECK_WAIT: Duration = Duration::from_millis(60);
const SYNC_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExpectedState {
  raised: bool,
  has_pending_notified: bool,
  waiter: String,
  second_has_pending_notified: bool,
  second_waiter: String,
  notify_count: usize,
  consume_count: usize,
}

#[derive(Debug, Deserialize)]
struct TraceRow {
  action: String,
  s: ExpectedState,
}

#[derive(Debug)]
struct Diverged {
  step: usize,
  action: String,
  detail: String,
}

struct ParkedThread {
  rx: mpsc::Receiver<(bool, Duration)>,
  handle: JoinHandle<()>,
}

struct Driver<'a> {
  signal: &'a Arc<TokioSignal>,
  waiter_phase: &'static str,
  second_waiter_phase: &'static str,
  notify_count: usize,
  consume_count: usize,
  armed_notified: Option<Notified<'a>>,
  second_armed_notified: Option<Notified<'a>>,
  first_woken_by_notify: bool,
  second_woken_by_notify: bool,
  parked: Option<ParkedThread>,
  second_parked: Option<ParkedThread>,
}

impl<'a> Driver<'a> {
  fn new(signal: &'a Arc<TokioSignal>) -> Self {
    Self {
      signal,
      waiter_phase: "Idle",
      second_waiter_phase: "Idle",
      notify_count: 0,
      consume_count: 0,
      armed_notified: None,
      second_armed_notified: None,
      first_woken_by_notify: false,
      second_woken_by_notify: false,
      parked: None,
      second_parked: None,
    }
  }

  fn spawn_sync_wait(&self, timeout: Duration) -> ParkedThread {
    let sig = Arc::clone(self.signal);
    let (started_tx, started_rx) = mpsc::channel();
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
      let _started = started_tx.send(());
      let start = Instant::now();
      let got = sig.wait(timeout);
      let _send = tx.send((got, start.elapsed()));
    });
    started_rx.recv_timeout(SYNC_TIMEOUT).expect("waiter thread started");
    thread::sleep(Duration::from_millis(10));
    ParkedThread { rx, handle }
  }

  fn finish_parked(parked: ParkedThread) -> (bool, Duration) {
    let result = parked.rx.recv_timeout(SYNC_TIMEOUT).expect("parked waiter finished");
    parked.handle.join().expect("waiter thread did not panic");
    result
  }

  fn step(&mut self, action: &str, next_action: Option<&str>, next_next_action: Option<&str>) {
    match action {
      | "init" | "initLosePreWaitNotify" | "initDoubleConsume" | "initSkipTimeoutRecheck" | "initWakeOnlyOneWaiter" => {
      },
      | "notify" => {
        if self.waiter_phase == "Parked" && matches!(next_action, Some("timeoutWaiter")) {
          // Exercise the exact timeout recheck race (`dispatch.rs` line 78):
          // raise `raised` while `block_until` times out without `notify_waiters`.
          self.signal.raised.store(true, Ordering::SeqCst);
        } else {
          self.signal.notify();
        }
        self.notify_count += 1;
        if self.waiter_phase == "Armed" || self.waiter_phase == "Parked" {
          self.first_woken_by_notify = true;
        }
        if self.second_waiter_phase == "Armed" || self.second_waiter_phase == "Parked" {
          self.second_woken_by_notify = true;
        }
      },
      | "beginWait" => {
        // Arm `notified()` BEFORE checking `raised`, matching `TokioSignal::wait`.
        let notified = self.signal.notify.notified();
        if self.signal.raised.swap(false, Ordering::SeqCst) {
          self.waiter_phase = "GotTrue";
          self.consume_count += 1;
          self.first_woken_by_notify = false;
        } else {
          self.armed_notified = Some(notified);
          self.waiter_phase = "Armed";
          self.first_woken_by_notify = false;
        }
      },
      | "parkWaiter" => {
        if let Some(notified) = self.armed_notified.take() {
          if self.first_woken_by_notify {
            // Unpolled `notified` created before `notify()` must complete immediately.
            let woke = block_until(notified, deadline_after(Duration::from_millis(50))).is_some();
            if woke && self.signal.raised.swap(false, Ordering::SeqCst) {
              self.waiter_phase = "GotTrue";
              self.consume_count += 1;
              self.first_woken_by_notify = false;
              return;
            }
          }
        }
        let timeout = if matches!(next_action, Some("timeoutWaiter"))
          || (matches!(next_action, Some("notify")) && matches!(next_next_action, Some("timeoutWaiter")))
        {
          TIMEOUT_RECHECK_WAIT
        } else {
          PARK_WAIT_TIMEOUT
        };
        self.parked = Some(self.spawn_sync_wait(timeout));
        self.waiter_phase = "Parked";
      },
      | "wakeParked" => {
        let (got, elapsed) = Self::finish_parked(self.parked.take().expect("first waiter parked"));
        assert!(elapsed < PARK_WAIT_TIMEOUT, "parked waiter must wake before timeout");
        self.first_woken_by_notify = false;
        if got {
          self.waiter_phase = "GotTrue";
          self.consume_count += 1;
        } else {
          self.waiter_phase = "Armed";
        }
      },
      | "timeoutWaiter" => {
        let (got, _elapsed) = Self::finish_parked(self.parked.take().expect("first waiter parked"));
        self.first_woken_by_notify = false;
        if got {
          self.waiter_phase = "GotTrue";
          self.consume_count += 1;
        } else {
          self.waiter_phase = "GotFalse";
        }
      },
      | "beginSecondWait" => {
        let notified = self.signal.notify.notified();
        if self.signal.raised.swap(false, Ordering::SeqCst) {
          self.second_waiter_phase = "GotTrue";
          self.consume_count += 1;
          self.second_woken_by_notify = false;
        } else {
          self.second_armed_notified = Some(notified);
          self.second_waiter_phase = "Armed";
          self.second_woken_by_notify = false;
        }
      },
      | "parkSecondWaiter" => {
        if self.second_parked.is_none() {
          self.second_armed_notified = None;
          let timeout = if matches!(next_action, Some("timeoutSecondWaiter")) {
            TIMEOUT_RECHECK_WAIT
          } else {
            Duration::from_millis(80)
          };
          self.second_parked = Some(self.spawn_sync_wait(timeout));
        }
        self.second_waiter_phase = "Parked";
      },
      | "wakeSecondParked" => {
        // First waiter already consumed `raised`; second waiter was woken by `notify_waiters`,
        // loops back to armed/parked until its timeout expires.
        self.second_woken_by_notify = false;
        self.second_waiter_phase = "Armed";
      },
      | "timeoutSecondWaiter" => {
        let (got, _elapsed) = Self::finish_parked(self.second_parked.take().expect("second waiter parked"));
        self.second_woken_by_notify = false;
        if got {
          self.second_waiter_phase = "GotTrue";
          self.consume_count += 1;
        } else {
          self.second_waiter_phase = "GotFalse";
        }
      },
      | other => panic!("unknown action in tokio_signal trace: {other}"),
    }
  }

  fn check(&self, step: usize, action: &str, expected: &ExpectedState) -> Result<(), Diverged> {
    if self.waiter_phase != expected.waiter {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("waiter: expected {}, got {}", expected.waiter, self.waiter_phase),
      });
    }
    if self.second_waiter_phase != expected.second_waiter {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("secondWaiter: expected {}, got {}", expected.second_waiter, self.second_waiter_phase),
      });
    }
    if self.first_woken_by_notify != expected.has_pending_notified {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!(
          "hasPendingNotified: expected {}, got {}",
          expected.has_pending_notified, self.first_woken_by_notify
        ),
      });
    }
    if self.second_woken_by_notify != expected.second_has_pending_notified {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!(
          "secondHasPendingNotified: expected {}, got {}",
          expected.second_has_pending_notified, self.second_woken_by_notify
        ),
      });
    }
    if self.notify_count != expected.notify_count {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("notifyCount: expected {}, got {}", expected.notify_count, self.notify_count),
      });
    }
    if self.consume_count != expected.consume_count {
      return Err(Diverged {
        step,
        action: action.to_string(),
        detail: format!("consumeCount: expected {}, got {}", expected.consume_count, self.consume_count),
      });
    }
    if self.parked.is_none() && self.second_parked.is_none() {
      let actual_raised = self.signal.raised.load(Ordering::SeqCst);
      if actual_raised != expected.raised {
        return Err(Diverged {
          step,
          action: action.to_string(),
          detail: format!("raised: expected {}, got {actual_raised}", expected.raised),
        });
      }
    }
    Ok(())
  }
}

impl Drop for Driver<'_> {
  fn drop(&mut self) {
    self.signal.notify();
    if let Some(parked) = self.parked.take() {
      let _join = parked.handle.join();
    }
    if let Some(parked) = self.second_parked.take() {
      let _join = parked.handle.join();
    }
  }
}

fn load_traces() -> BTreeMap<String, Vec<TraceRow>> {
  serde_json::from_str(include_str!("../tests/tokio_signal_traces.json")).expect("tokio_signal fixture decodes")
}

fn replay(name: &str) -> Result<(), Diverged> {
  let traces = load_traces();
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let signal = Arc::new(TokioSignal::new());
  let mut driver = Driver::new(&signal);
  for (idx, row) in rows.iter().enumerate() {
    let next_action = rows.get(idx + 1).map(|next| next.action.as_str());
    let next_next_action = rows.get(idx + 2).map(|next| next.action.as_str());
    driver.step(&row.action, next_action, next_next_action);
    driver.check(idx, &row.action, &row.s)?;
  }
  Ok(())
}

#[test]
fn tokio_signal_replays_positive_runs() {
  for run in [
    "notifyBeforeWaitConsumesOnceTest",
    "notifyBetweenArmAndParkIsNotLostTest",
    "notifyWhileParkedWakesWaiterTest",
    "timeoutRecheckCapturesConcurrentNotifyTest",
    "twoParkedWaitersBothWakeAndOneConsumesTest",
  ] {
    replay(run).unwrap_or_else(|err| panic!("{run} diverged at step {} ({}): {}", err.step, err.action, err.detail));
  }
}

#[test]
fn tokio_signal_rejects_negative_control_runs() {
  for (run, expected_action, expected_detail) in [
    ("losePreWaitNotifyViolatesInvariantTest", "notify", "hasPendingNotified: expected false, got true"),
    ("doubleConsumeViolatesInvariantTest", "beginWait", "raised: expected true, got false"),
    ("skipTimeoutRecheckViolatesInvariantTest", "timeoutWaiter", "waiter: expected GotFalse, got GotTrue"),
    ("wakeOnlyOneWaiterViolatesInvariantTest", "notify", "secondHasPendingNotified: expected false, got true"),
  ] {
    let err = replay(run).expect_err(&format!("broken run {run} must diverge from production TokioSignal"));
    assert_eq!(err.action, expected_action, "unexpected divergence action for {run}: {}", err.detail);
    assert!(
      err.detail.contains(expected_detail),
      "unexpected divergence detail for {run}: expected `{expected_detail}` in `{}`",
      err.detail
    );
  }
}
