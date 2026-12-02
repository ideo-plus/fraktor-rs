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

//! The scheduler settings of an actor system.

use alloc::string::String;
use core::time::Duration;

#[cfg(test)]
#[path = "scheduler_settings_test.rs"]
mod tests;

/// The values the scheduler runs with.
///
/// Mirrors the scheduler section of Pekko's configuration: the port has
/// no configuration layer, so the tick duration is handed in as a value
/// and placed in the system's setup, where
/// [`ActorSystem::with_setup`](crate::kernel::actor_system::ActorSystem::with_setup)
/// reads it before any actor starts.
///
/// The tick duration bounds every timer the system arms. Pekko's
/// `LightArrayRevolverScheduler` rejects a timer whose delay does not
/// fit in `Int.MaxValue` ticks, so the longest delay is the tick
/// duration times `i32::MAX`. With the default tick of 10 ms the limit
/// is [`FSM_TIMER_MAX_DELAY`](crate::kernel::actor::FSM_TIMER_MAX_DELAY).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SchedulerSettings {
  tick_duration: Duration,
  ticks_per_wheel: u32,
  shutdown_timeout: Duration,
}

impl crate::kernel::setup::Setup for SchedulerSettings {}

impl SchedulerSettings {
  /// The tick duration Pekko's `reference.conf` gives by default: 10 ms.
  pub const DEFAULT_TICK_DURATION: Duration = Duration::from_millis(10);

  /// The number of wheel buckets Pekko's `reference.conf` gives by default: 512.
  pub const DEFAULT_TICKS_PER_WHEEL: u32 = 512;

  /// The shutdown timeout Pekko's `reference.conf` gives by default: 5 s.
  pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

  /// Returns the settings with [`DEFAULT_TICK_DURATION`](Self::DEFAULT_TICK_DURATION),
  /// [`DEFAULT_TICKS_PER_WHEEL`](Self::DEFAULT_TICKS_PER_WHEEL), and
  /// [`DEFAULT_SHUTDOWN_TIMEOUT`](Self::DEFAULT_SHUTDOWN_TIMEOUT).
  pub fn defaults() -> Self {
    Self {
      tick_duration: Self::DEFAULT_TICK_DURATION,
      ticks_per_wheel: Self::DEFAULT_TICKS_PER_WHEEL,
      shutdown_timeout: Self::DEFAULT_SHUTDOWN_TIMEOUT,
    }
  }

  /// Creates settings whose scheduler ticks every `tick_duration`.
  ///
  /// # Panics
  ///
  /// Panics when `tick_duration` is below 1 ms, or below 10 ms on
  /// Windows, as Pekko's `LightArrayRevolverScheduler` rejects such a
  /// tick when `error-on-tick-duration-verification-failed` is on.
  pub fn new(tick_duration: Duration) -> Self {
    if cfg!(windows) {
      if tick_duration < Duration::from_millis(10) {
        panic!("requirement failed: minimum supported pekko.scheduler.tick-duration on Windows is 10ms");
      }
    } else if tick_duration < Duration::from_millis(1) {
      panic!("requirement failed: minimum supported pekko.scheduler.tick-duration is 1ms");
    }
    Self {
      tick_duration,
      ticks_per_wheel: Self::DEFAULT_TICKS_PER_WHEEL,
      shutdown_timeout: Self::DEFAULT_SHUTDOWN_TIMEOUT,
    }
  }

  /// Returns a copy of these settings with `ticks_per_wheel` buckets in the
  /// revolving wheel.
  ///
  /// # Panics
  ///
  /// Panics when `ticks_per_wheel` is not a positive power of two, matching
  /// Pekko's `LightArrayRevolverScheduler` requirement.
  pub fn with_ticks_per_wheel(mut self, ticks_per_wheel: u32) -> Self {
    if !ticks_per_wheel.is_power_of_two() {
      panic!("ticks-per-wheel must be a power of 2");
    }
    self.ticks_per_wheel = ticks_per_wheel;
    self
  }

  /// Returns a copy of these settings with `shutdown_timeout` as the shutdown
  /// wait limit.
  pub fn with_shutdown_timeout(mut self, shutdown_timeout: Duration) -> Self {
    self.shutdown_timeout = shutdown_timeout;
    self
  }

  /// Returns the tick duration.
  pub fn tick_duration(&self) -> Duration {
    self.tick_duration
  }

  /// Returns the number of buckets in the revolving wheel.
  pub fn ticks_per_wheel(&self) -> u32 {
    self.ticks_per_wheel
  }

  /// Returns the shutdown timeout.
  pub fn shutdown_timeout(&self) -> Duration {
    self.shutdown_timeout
  }

  /// Returns the longest delay the scheduler arms: the tick duration
  /// times `i32::MAX`, saturating at the largest `Duration`.
  pub fn max_delay(&self) -> Duration {
    self.tick_duration.saturating_mul(i32::MAX as u32)
  }
}

/// Rejects a delay the scheduler cannot arm, answering with Pekko's
/// `checkMaxDelay` text.
///
/// The delay is counted in ticks of `tick_duration`, rounded up, as
/// Pekko's `roundUp` runs before `checkMaxDelay` reads the delay. A
/// delay whose ticks fit in `i32::MAX` is accepted; a longer one is
/// answered with the text naming the delay rounded up to the tick and
/// the longest delay, both in whole seconds.
pub(crate) fn check_max_delay(tick_duration: Duration, delay: Duration) -> Result<(), String> {
  let tick_nanos: u128 = tick_duration.as_nanos();
  let ticks: u128 = if tick_nanos == 0 { 0 } else { delay.as_nanos().div_ceil(tick_nanos) };
  if ticks <= i32::MAX as u128 {
    return Ok(());
  }
  let delay_seconds = ticks.saturating_mul(tick_nanos) / 1_000_000_000;
  let max_seconds = (tick_nanos.saturating_mul(i32::MAX as u128) / 1_000_000_000).saturating_sub(1);
  Err(alloc::format!(
    "Task scheduled with [{delay_seconds}] seconds delay, which is too far in future, maximum delay is [{max_seconds}] seconds"
  ))
}

/// Rejects a delay the scheduler cannot arm, answering with Pekko's
/// `checkMaxDelay` text; [`Ok`] when the delay is accepted.
#[doc(hidden)]
pub fn scheduler_check_max_delay(tick_duration: Duration, delay: Duration) -> Result<(), String> {
  check_max_delay(tick_duration, delay)
}
