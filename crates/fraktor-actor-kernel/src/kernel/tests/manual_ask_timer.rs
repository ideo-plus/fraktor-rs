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

//! A clock and deadline timer for an ask that a test moves by hand, so that a
//! test of the ask's deadline does not depend on how long its own steps take.
//!
//! Both live on the test's thread: the clock reads what the test set, and the
//! timer keeps each decision until the test runs the ones that are due. A
//! stopped decision is kept and never runs, as the standard library's
//! deadline timer keeps it until its time.

use core::cell::{Cell, RefCell};
use core::time::Duration;
use std::boxed::Box;
use std::vec::Vec;

use fraktor_actor_port::DeadlineDecision;

use crate::kernel::pattern::{AskDeadline, AskTimer};
use crate::kernel::routing::AskTimeoutException;

/// A decision the timer keeps, the time it is due at, and whether it was
/// stopped.
use core::fmt;
use std::thread_local;
struct Held {
  due: Duration,
  decide: Option<DeadlineDecision>,
  stopped: bool,
}

thread_local! {
  static NOW: Cell<Duration> = const { Cell::new(Duration::ZERO) };
  static HELD: RefCell<Vec<Held>> = const { RefCell::new(Vec::new()) };
}

/// The ask timer whose clock and decisions this thread's test moves.
pub(crate) const MANUAL_ASK_TIMER: AskTimer = AskTimer { schedule_after: hold, now: read };

fn read() -> Duration {
  NOW.with(Cell::get)
}

fn hold(delay: Duration, decide: DeadlineDecision) -> Box<dyn FnOnce() + Send> {
  let due = read().saturating_add(delay);
  let index = HELD.with(|held| {
    let mut held = held.borrow_mut();
    held.push(Held { due, decide: Some(decide), stopped: false });
    held.len() - 1
  });
  Box::new(move || HELD.with(|held| held.borrow_mut()[index].stopped = true))
}

/// The deadline `timeout` from now on the manual clock, failing with the
/// exception an ask to `target` of `message_type` expires with.
pub(crate) fn manual_deadline(timeout: Duration, target: &dyn fmt::Display, message_type: &str) -> AskDeadline {
  AskDeadline::At(read().saturating_add(timeout), AskTimeoutException::timed_out(target, timeout, message_type))
}

/// Moves the manual clock forward by `by`, without running any decision.
pub(crate) fn advance_manual_clock(by: Duration) {
  NOW.with(|now| now.set(now.get().saturating_add(by)));
}

/// Runs the decisions that are due and not stopped, and the deliveries they
/// hand back, until none is left; a decision may schedule another.
pub(crate) fn run_due_decisions() {
  loop {
    let now = read();
    let due = HELD.with(|held| {
      held
        .borrow_mut()
        .iter_mut()
        .find(|held| !held.stopped && held.due <= now && held.decide.is_some())
        .and_then(|held| held.decide.take())
    });
    let Some(decide) = due else {
      return;
    };
    if let Some(delivery) = decide() {
      delivery();
    }
  }
}

/// The decisions on this thread that are armed: not stopped and not run.
pub(crate) fn armed_decisions() -> usize {
  HELD.with(|held| held.borrow().iter().filter(|held| !held.stopped && held.decide.is_some()).count())
}
