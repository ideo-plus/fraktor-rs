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

//! A timer of a known number of operations, stopped once.

use core::time::Duration;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

#[cfg(test)]
#[path = "known_ops_in_timespan_timer_test.rs"]
mod tests;

/// The state the clones of a [`KnownOpsInTimespanTimer`] share.
struct TimerState {
  started_at: Instant,
  started_epoch_nanos: i64,
  stopped_at: Mutex<Option<Instant>>,
}

/// Measures the time a known number of operations take. Clones share the
/// state.
///
/// Mirrors `org.apache.pekko.testkit.metrics.KnownOpsInTimespanTimer`.
#[derive(Clone)]
pub struct KnownOpsInTimespanTimer {
  expected_ops: i64,
  state: Arc<TimerState>,
}

impl KnownOpsInTimespanTimer {
  /// Starts a timer of `expected_ops` operations.
  #[must_use]
  pub fn new(expected_ops: i64) -> Self {
    Self {
      expected_ops,
      state: Arc::new(TimerState {
        started_at: Instant::now(),
        started_epoch_nanos: epoch_nanos_now(),
        stopped_at: Mutex::new(None),
      }),
    }
  }

  /// Stops the timer. Only the first call returns `true`.
  #[must_use]
  pub fn stop(&self) -> bool {
    let mut stopped_at = self.state.stopped_at.lock().expect("timer lock");
    if stopped_at.is_some() {
      return false;
    }
    *stopped_at = Some(Instant::now());
    true
  }

  /// Returns the expected number of operations.
  ///
  /// Mirrors `getCount`.
  #[must_use]
  pub fn count(&self) -> i64 {
    self.expected_ops
  }

  /// Returns the elapsed time in signed nanoseconds.
  ///
  /// A stopped timer returns the monotonic time between the start and the
  /// stop, saturated to [`i64::MAX`]. Before the stop it returns the
  /// negation of the Unix epoch reading taken at construction, with that
  /// reading saturated to `0..=i64::MAX`, so a clock before the epoch reads
  /// as zero and the value stays fixed until the stop. The value therefore
  /// measures the time of a stopped timer only; it does not grow while the
  /// timer runs and it cannot be compared with another timer's value.
  #[must_use]
  pub fn elapsed(&self) -> i64 {
    let stopped_at = self.state.stopped_at.lock().expect("timer lock");
    match *stopped_at {
      | Some(stopped_at) => duration_nanos_saturating(stopped_at.duration_since(self.state.started_at)),
      | None => 0_i64.wrapping_sub(self.state.started_epoch_nanos),
    }
  }

  /// Returns the average nanoseconds per operation, truncated toward zero
  /// and saturated to [`i64`].
  ///
  /// Mirrors `avgDuration`. Computed from the value [`Self::elapsed`] reads
  /// for this call.
  #[must_use]
  pub fn avg_duration_nanos(&self) -> i64 {
    average_nanos(self.elapsed(), self.expected_ops)
  }

  /// Returns the operations per second.
  ///
  /// Mirrors `opsPerSecond`. Computed from the value [`Self::elapsed`] reads
  /// for this call; it is infinite for a zero elapsed time and NaN when both
  /// the operations and the elapsed time are zero.
  #[must_use]
  pub fn ops_per_second(&self) -> f64 {
    operations_per_second(self.elapsed(), self.expected_ops)
  }
}

/// The average nanoseconds per operation, truncated toward zero and
/// saturated to [`i64`]. Shared by the public getter and the console report.
pub(crate) fn average_nanos(elapsed_nanos: i64, ops: i64) -> i64 {
  (elapsed_nanos as f64 / ops as f64) as i64
}

/// The operations per second for a signed elapsed time. Shared by the public
/// getter and the console report.
pub(crate) fn operations_per_second(elapsed_nanos: i64, ops: i64) -> f64 {
  ops as f64 / (elapsed_nanos as f64 / 1_000_000_000.0)
}

/// The nanoseconds in `duration`, saturated to [`i64::MAX`].
fn duration_nanos_saturating(duration: Duration) -> i64 {
  i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX)
}

/// The nanoseconds between the Unix epoch and `time`, saturated to
/// `0..=i64::MAX`. A clock before the epoch reads as zero.
fn epoch_nanos_at(time: SystemTime) -> i64 {
  match time.duration_since(UNIX_EPOCH) {
    | Ok(since) => duration_nanos_saturating(since),
    | Err(_) => 0,
  }
}

/// The nanoseconds between the Unix epoch and now, saturated as
/// [`epoch_nanos_at`] saturates.
fn epoch_nanos_now() -> i64 {
  epoch_nanos_at(SystemTime::now())
}
