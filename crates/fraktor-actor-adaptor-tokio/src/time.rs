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

//! A clock backed by tokio's monotonic instant.

use core::time::Duration;

use fraktor_actor_port::Clock;
use tokio::time::Instant;

#[cfg(test)]
#[path = "time_test.rs"]
mod tests;

/// Reports monotonic time from tokio's [`Instant`].
///
/// The epoch is the instant the clock is created; the port only compares
/// elapsed durations. Inside a runtime whose clock a test paused, the time
/// moves only as the test advances it.
///
/// Use it as the system's clock only, never for the deadline of a wait
/// (design §2.3).
pub struct TokioClock {
  epoch: Instant,
}

impl TokioClock {
  /// Creates a clock whose epoch is now.
  pub fn new() -> Self {
    Self { epoch: Instant::now() }
  }
}

impl Default for TokioClock {
  fn default() -> Self {
    Self::new()
  }
}

impl Clock for TokioClock {
  fn monotonic(&self) -> Duration {
    self.epoch.elapsed()
  }
}
