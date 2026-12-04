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

//! The blocking wait a `std` caller adds to a [`TerminationFuture`], and the
//! `close` of an [`ActorSystem`] that is built on it.

use alloc::sync::Arc;
use core::error::Error;
use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::task::Wake;
use std::time::Instant;

use crate::kernel::actor::Terminated;
use crate::kernel::actor_system::coordinated_shutdown::CoordinatedShutdownSettings;
use crate::kernel::actor_system::{ActorSystem, TerminationFailure, TerminationFuture};

#[cfg(test)]
#[path = "termination_wait_error_test.rs"]
mod tests;

/// The reason a blocking wait for a terminated system returned nothing.
///
/// Mirrors the blocking read a caller of `ActorSystem.getWhenTerminated`
/// makes through the `CompletionStage` bridge (`ActorSystem.scala:1034`).
/// It only covers the caller's waiting limit. A system that ended because
/// its root guardian failed answers `Err(TerminationFailure)` as the
/// outcome of the wait, not as this error, so a caller can tell "the system
/// has not ended yet" from "the system ended badly".
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum TerminationWaitError {
  /// The caller's waiting limit elapsed before the system terminated.
  WaitTimedOut,
}

impl fmt::Display for TerminationWaitError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::WaitTimedOut => formatter.write_str("the actor system did not terminate within the wait limit"),
    }
  }
}

impl Error for TerminationWaitError {}

/// The flag and condition variable that turn a completion wake into a wake
/// of a blocking thread.
struct WaitSignal {
  woken: Mutex<bool>,
  signal: Condvar,
}

impl WaitSignal {
  fn new() -> Self {
    Self { woken: Mutex::new(false), signal: Condvar::new() }
  }

  fn lock(&self) -> MutexGuard<'_, bool> {
    self.woken.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  /// Waits at most `max` for a wake; returns at once when one already came.
  fn wait(&self, max: Duration) {
    let mut woken = self.lock();
    if !*woken {
      let (next, _) = self.signal.wait_timeout(woken, max).unwrap_or_else(|poisoned| poisoned.into_inner());
      woken = next;
    }
    *woken = false;
  }
}

impl Wake for WaitSignal {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    let mut woken = self.lock();
    *woken = true;
    self.signal.notify_all();
  }
}

impl TerminationFuture {
  /// Waits at most `max` for the system to terminate and returns its outcome.
  ///
  /// # Panics
  ///
  /// Panics when the wait limit elapses before the system terminates, as
  /// `AskFuture::await_result` does. A system that ended because its root
  /// guardian failed answers `Err(TerminationFailure)` instead.
  pub fn await_result(&self, max: Duration) -> Result<Terminated, TerminationFailure> {
    match self.try_await_result(max) {
      | Ok(outcome) => outcome,
      | Err(TerminationWaitError::WaitTimedOut) => {
        panic!("timeout ({max:?}) while waiting for the actor system to terminate")
      },
    }
  }

  /// Waits at most `max` for the system to terminate.
  ///
  /// Returns `Err(TerminationWaitError::WaitTimedOut)` when the wait limit
  /// elapses first. Otherwise the system's outcome is returned: a normal end
  /// as `Ok(Terminated)` and a root guardian failure as
  /// `Err(TerminationFailure)`.
  ///
  /// When a wait driver is registered for the system's shard, the wait drives
  /// the system the way `AskFuture::try_await_result` does, so a single
  /// threaded test can end its own system. A system without a registered
  /// driver only waits on the condition variable, so another thread has to
  /// end it.
  pub fn try_await_result(
    &self,
    max: Duration,
  ) -> Result<Result<Terminated, TerminationFailure>, TerminationWaitError> {
    let deadline = Instant::now() + max;
    let signal = Arc::new(WaitSignal::new());
    let waker = Waker::from(Arc::clone(&signal));
    let mut context = Context::from_waker(&waker);
    let mut future = self.clone();
    loop {
      if let Poll::Ready(outcome) = Pin::new(&mut future).poll(&mut context) {
        return Ok(outcome);
      }
      let now = Instant::now();
      if now >= deadline {
        return Err(TerminationWaitError::WaitTimedOut);
      }
      // The poll above registered this wait's waker, so a completion the
      // driver reaches wakes this thread after `drive_until` returns.
      crate::adaptor::ask_driver::drive_until(self.driver_key(), deadline.saturating_duration_since(now), || {
        self.is_completed()
      });
      if let Poll::Ready(outcome) = Pin::new(&mut future).poll(&mut context) {
        return Ok(outcome);
      }
      let now = Instant::now();
      if now >= deadline {
        return Err(TerminationWaitError::WaitTimedOut);
      }
      signal.wait(deadline.saturating_duration_since(now));
    }
  }
}

impl ActorSystem {
  /// Terminates the system and waits for it to end.
  ///
  /// Mirrors `ActorSystem.close` (`ActorSystem.scala:1137-1141`), the
  /// `AutoCloseable` side of the system: `terminate()`, and then a wait of at
  /// most `pekko.coordinated-shutdown.close-actor-system-timeout` for
  /// `whenTerminated`. The limit is read from the
  /// [`CoordinatedShutdownSettings`] of the system's setup, 60 seconds by
  /// default. Once it returns `Ok`, the future of
  /// [`when_terminated`](ActorSystem::when_terminated) is complete. A system
  /// that ended because its root guardian failed has ended too, so `close`
  /// answers `Ok` for it, as the original's `whenTerminated` completes in
  /// either case.
  ///
  /// The original's dispatcher threads finish the termination while `close`
  /// waits. Here the wait drives the system itself, one message at a time, so
  /// an end that `terminate()` does not finish, such as one whose termination
  /// hook answers later from another thread, is finished by the wait.
  /// Dropping the system only terminates it, as before.
  ///
  /// # Errors
  ///
  /// Returns [`TerminationWaitError::WaitTimedOut`] when the system has not
  /// ended within the limit, where the original throws `TimeoutException`.
  pub fn close(&mut self) -> Result<(), TerminationWaitError> {
    let limit = self.setup().get::<CoordinatedShutdownSettings>().map_or_else(
      || CoordinatedShutdownSettings::defaults().close_actor_system_timeout(),
      CoordinatedShutdownSettings::close_actor_system_timeout,
    );
    let future = self.terminate();
    if crate::adaptor::ask_driver::drive_with(limit, || self.run_one(), || future.is_completed()) {
      Ok(())
    } else {
      Err(TerminationWaitError::WaitTimedOut)
    }
  }
}
