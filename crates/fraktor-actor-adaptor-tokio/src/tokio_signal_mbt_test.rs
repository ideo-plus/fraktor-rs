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

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc,
  },
  task::Wake,
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor_port::{AsyncWakeSignal, WakeSignal};
use serde::Deserialize;

use crate::TokioSignal;

const PARK_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
const SYNC_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExpectedState {
  raised: bool,
  waiter: String,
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

struct FlagWaker(AtomicBool);

impl Wake for FlagWaker {
  fn wake(self: Arc<Self>) {
    self.0.store(true, Ordering::SeqCst);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.store(true, Ordering::SeqCst);
  }
}

struct Driver {
  signal: Arc<TokioSignal>,
  waiter_phase: &'static str,
  notify_count: usize,
  consume_count: usize,
  async_waiter: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
  flag_waker: Arc<FlagWaker>,
  parked_rx: Option<mpsc::Receiver<bool>>,
  parked_handle: Option<JoinHandle<()>>,
  notified_while_parked: bool,
}

impl Driver {
  fn new() -> Self {
    Self {
      signal: Arc::new(TokioSignal::new()),
      waiter_phase: "Idle",
      notify_count: 0,
      consume_count: 0,
      async_waiter: None,
      flag_waker: Arc::new(FlagWaker(AtomicBool::new(false))),
      parked_rx: None,
      parked_handle: None,
      notified_while_parked: false,
    }
  }

  fn peek_raised(&self) -> bool {
    if self.signal.wait(Duration::ZERO) {
      self.signal.notify();
      true
    } else {
      false
    }
  }

  fn poll_async_waiter(&mut self) -> bool {
    let waker = Waker::from(Arc::clone(&self.flag_waker));
    let mut cx = Context::from_waker(&waker);
    let fut = self.async_waiter.as_mut().expect("async waiter armed");
    matches!(fut.as_mut().poll(&mut cx), Poll::Ready(()))
  }

  fn step(&mut self, action: &str, next_action: Option<&str>) {
    match action {
      | "init" | "initLosePreWaitNotify" | "initDoubleConsume" | "initSkipTimeoutRecheck" => {},
      | "notify" => {
        self.signal.notify();
        self.notify_count += 1;
        if self.waiter_phase == "Parked" {
          self.notified_while_parked = true;
        }
      },
      | "beginWait" => {
        if self.signal.wait(Duration::ZERO) {
          self.waiter_phase = "GotTrue";
          self.consume_count += 1;
          return;
        }
        let sig = Arc::clone(&self.signal);
        let fut: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(async move {
          sig.wait_async(None).await;
        });
        self.async_waiter = Some(fut);
        if self.poll_async_waiter() {
          self.async_waiter = None;
          self.waiter_phase = "GotTrue";
          self.consume_count += 1;
        } else {
          self.waiter_phase = "Armed";
        }
      },
      | "parkWaiter" => {
        if self.async_waiter.is_some() && self.poll_async_waiter() {
          self.async_waiter = None;
          self.waiter_phase = "GotTrue";
          self.consume_count += 1;
          return;
        }
        self.async_waiter = None;
        self.notified_while_parked = false;
        if matches!(next_action, Some("notify")) {
          self.waiter_phase = "Parked";
          return;
        }
        let sig = Arc::clone(&self.signal);
        let (tx, rx) = mpsc::channel();
        let timeout =
          if matches!(next_action, Some("timeoutWaiter")) { Duration::from_millis(15) } else { PARK_WAIT_TIMEOUT };
        let handle = thread::spawn(move || {
          let got = sig.wait(timeout);
          let _send = tx.send(got);
        });
        self.parked_rx = Some(rx);
        self.parked_handle = Some(handle);
        self.waiter_phase = "Parked";
      },
      | "wakeParked" => {
        if let Some(rx) = self.parked_rx.take() {
          let got = rx.recv_timeout(SYNC_TIMEOUT).expect("parked waiter woke");
          if let Some(handle) = self.parked_handle.take() {
            handle.join().expect("waiter thread did not panic");
          }
          if got {
            self.waiter_phase = "GotTrue";
            self.consume_count += 1;
          } else {
            self.waiter_phase = "GotFalse";
          }
        } else {
          let sig = Arc::clone(&self.signal);
          let got = sig.wait(PARK_WAIT_TIMEOUT);
          if got {
            self.waiter_phase = "GotTrue";
            self.consume_count += 1;
          } else {
            self.waiter_phase = "GotFalse";
          }
        }
      },
      | "timeoutWaiter" => {
        let got = if let Some(rx) = self.parked_rx.take() {
          let outcome = rx.recv_timeout(SYNC_TIMEOUT).expect("parked waiter timed out");
          if let Some(handle) = self.parked_handle.take() {
            handle.join().expect("waiter thread did not panic");
          }
          outcome
        } else {
          // Deadline already elapsed: exercises block_until returning None
          // followed by TokioSignal::wait's final `raised.swap(false)` recheck.
          self.signal.wait(Duration::ZERO)
        };
        if got {
          self.waiter_phase = "GotTrue";
          self.consume_count += 1;
        } else {
          self.waiter_phase = "GotFalse";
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
    if self.parked_handle.is_none() {
      let actual_raised = self.peek_raised();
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

impl Drop for Driver {
  fn drop(&mut self) {
    self.signal.notify();
    if let Some(handle) = self.parked_handle.take() {
      let _join = handle.join();
    }
  }
}

fn load_traces() -> BTreeMap<String, Vec<TraceRow>> {
  serde_json::from_str(include_str!("../tests/tokio_signal_traces.json")).expect("tokio_signal fixture decodes")
}

fn replay(name: &str) -> Result<(), Diverged> {
  let traces = load_traces();
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let mut driver = Driver::new();
  for (idx, row) in rows.iter().enumerate() {
    let next_action = rows.get(idx + 1).map(|next| next.action.as_str());
    driver.step(&row.action, next_action);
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
  ] {
    replay(run).unwrap_or_else(|err| panic!("{run} diverged at step {} ({}): {}", err.step, err.action, err.detail));
  }
}

#[test]
fn tokio_signal_rejects_negative_control_runs() {
  for (run, expected_action) in [
    ("losePreWaitNotifyViolatesInvariantTest", "parkWaiter"),
    ("doubleConsumeViolatesInvariantTest", "beginWait"),
    ("skipTimeoutRecheckViolatesInvariantTest", "timeoutWaiter"),
  ] {
    let err = replay(run).expect_err(&format!("broken run {run} must diverge from production TokioSignal"));
    assert_eq!(err.action, expected_action, "unexpected divergence action for {run}: {}", err.detail);
  }
}
