// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The future that completes when an actor system terminates.

use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};

use super::termination_failure::TerminationFailure;
use crate::kernel::actor::Terminated;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "termination_future_test.rs"]
mod tests;

/// The outcome a terminated system reports: its root guardian, or the
/// failure that ended it.
pub(crate) type TerminationOutcome = Result<Terminated, TerminationFailure>;

/// The state a [`TerminationFuture`] reads and the executor completes.
///
/// A completion keeps the first outcome, as Pekko's `Promise` does, and
/// hands out the wakers that were waiting so the caller can wake them
/// after the lock is released.
pub(crate) struct TerminationSlot {
  outcome: Option<TerminationOutcome>,
  wakers: Vec<Waker>,
}

impl TerminationSlot {
  fn new() -> Self {
    Self { outcome: None, wakers: Vec::new() }
  }

  fn outcome(&self) -> Option<TerminationOutcome> {
    self.outcome.clone()
  }

  fn complete(&mut self, outcome: &mut Option<TerminationOutcome>) -> Vec<Waker> {
    if self.outcome.is_some() {
      return Vec::new();
    }
    self.outcome = outcome.take();
    core::mem::take(&mut self.wakers)
  }

  fn register(&mut self, waker: &mut Option<Waker>) -> Option<TerminationOutcome> {
    if let Some(outcome) = &self.outcome {
      return Some(outcome.clone());
    }
    if waker.as_ref().is_some_and(|waker| !self.wakers.iter().any(|registered| registered.will_wake(waker))) {
      self.wakers.extend(waker.take());
    }
    None
  }
}

/// The end of an actor system, readable before and after it finishes.
///
/// Mirrors `ActorSystem.whenTerminated` (`ActorSystem.scala:710`), which is a
/// `Future[Terminated]` that completes with the root guardian when the system
/// ends and fails with the reason that ended it when its root guardian fails
/// (`ActorRefProvider.scala:464-468` and `:483-488`). The value is a handle into
/// shared state, so a copy taken before the system ends observes the outcome
/// afterwards, and the call to take it never borrows the executor.
///
/// [`result`](Self::result) reads the outcome without waiting. The `Future`
/// implementation lets a caller await it, and the `std` adaptor adds a
/// blocking wait.
#[derive(Clone)]
pub struct TerminationFuture {
  slot: Arc<spin::Mutex<TerminationSlot>>,
  driver_key: usize,
}

impl TerminationFuture {
  pub(crate) fn new(driver_key: usize) -> Self {
    Self { slot: Arc::new(spin::Mutex::new(TerminationSlot::new())), driver_key }
  }

  /// Returns whether the system has terminated.
  pub fn is_completed(&self) -> bool {
    self.slot.lock().outcome.is_some()
  }

  /// Returns the outcome once the system has terminated, or `None` before.
  ///
  /// A normal end answers `Ok` with the root guardian's [`Terminated`], and
  /// a root guardian failure answers `Err` with its [`TerminationFailure`].
  /// A failure of `/user` or `/system` still ends the system normally, as the
  /// original's root guardian strategy stops it without a failure of its own.
  pub fn result(&self) -> Option<TerminationOutcome> {
    self.slot.lock().outcome()
  }

  /// Records that the system has ended and returns the wakers to wake.
  ///
  /// Idempotent: a second call keeps the outcome recorded first, so a
  /// failure reported before a later `terminate` is never overwritten.
  pub(crate) fn complete(&self, outcome: TerminationOutcome) -> Vec<Waker> {
    let mut pending = Some(outcome);
    let wakers = self.slot.lock().complete(&mut pending);
    drop(pending);
    wakers
  }

  /// Returns the identity of the shard a blocking wait drives.
  pub(crate) fn driver_key(&self) -> usize {
    self.driver_key
  }
}

impl Future for TerminationFuture {
  type Output = TerminationOutcome;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let mut waker = Some(context.waker().clone());
    let outcome = self.slot.lock().register(&mut waker);
    match outcome {
      | Some(outcome) => Poll::Ready(outcome),
      | None => Poll::Pending,
    }
  }
}

impl fmt::Debug for TerminationFuture {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("TerminationFuture").field("completed", &self.is_completed()).finish()
  }
}
