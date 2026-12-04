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

//! Unit tests for [`TokioTickDriver`](super::TokioTickDriver) on a paused
//! clock.

use core::time::Duration;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use fraktor_actor_port::scheduler::{SchedulerTick, TickOutcome};
use tokio::runtime::Builder;
use tokio::sync::oneshot;

use super::TokioTickDriver;

/// A wheel that reports the scripted outcomes in turn, then the closing one.
/// The second outcome's step sends on `reached`.
struct ScriptedTick {
  outcomes: Mutex<VecDeque<TickOutcome>>,
  reached: Mutex<Option<oneshot::Sender<()>>>,
  closed: AtomicBool,
}

impl SchedulerTick for ScriptedTick {
  fn next_tick(&self) -> TickOutcome {
    if self.closed.load(Ordering::SeqCst) {
      return TickOutcome::Stopped;
    }
    let mut outcomes = self.outcomes.lock().unwrap();
    let outcome = outcomes.pop_front().unwrap_or(TickOutcome::Stopped);
    if outcomes.is_empty() {
      if let Some(reached) = self.reached.lock().unwrap().take() {
        reached.send(()).ok();
      }
    }
    outcome
  }

  fn close(&self) {
    self.closed.store(true, Ordering::SeqCst);
  }

  fn is_closed(&self) -> bool {
    self.closed.load(Ordering::SeqCst)
  }
}

#[test]
fn the_driver_sleeps_on_the_runtime_timer_so_a_paused_clock_skips_the_sleep() {
  const SLEEP: Duration = Duration::from_secs(3600);
  let runtime = Builder::new_current_thread().enable_time().start_paused(true).build().expect("the runtime builds");
  let (reached, step_after_sleep) = oneshot::channel();
  let wheel = Arc::new(ScriptedTick {
    outcomes: Mutex::new(VecDeque::from([TickOutcome::Sleep(SLEEP), TickOutcome::Advanced])),
    reached: Mutex::new(Some(reached)),
    closed: AtomicBool::new(false),
  });
  let started = Instant::now();

  let driver = TokioTickDriver::start(runtime.handle(), Arc::clone(&wheel));
  let slept = runtime.block_on(async {
    let before = tokio::time::Instant::now();
    step_after_sleep.await.expect("the driver steps the wheel past the sleep");
    before.elapsed()
  });
  driver.close();

  assert!(slept >= SLEEP, "the runtime's clock moved past the wheel's sleep");
  assert!(started.elapsed() < Duration::from_secs(60), "the thread did not sleep the wheel's sleep");
  assert!(wheel.is_closed());
}
