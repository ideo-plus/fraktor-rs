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

//! Rounds positive delays up to the next multiple of the scheduler tick duration.

use core::time::Duration;

#[cfg(test)]
#[path = "round_up_test.rs"]
mod tests;

const NANOS_PER_SEC: u128 = 1_000_000_000;

/// Rounds `delay` up to a multiple of `tick_duration` so a task never fires
/// earlier than requested.
///
/// Mirrors `LightArrayRevolverScheduler.roundUp`: returns `Duration::ZERO` when
/// `delay` is zero, and otherwise returns the smallest multiple `r` of
/// `tick_duration` such that `r >= delay` and `r - delay < tick_duration`
/// (saturating at [`Duration::MAX`] on overflow).
pub(crate) fn round_up(delay: Duration, tick_duration: Duration) -> Duration {
  if delay.is_zero() || tick_duration.is_zero() {
    return delay;
  }
  let delay_nanos = delay.as_nanos();
  let tick_nanos = tick_duration.as_nanos();
  let rounded_nanos = delay_nanos.div_ceil(tick_nanos).saturating_mul(tick_nanos);
  let secs = rounded_nanos / NANOS_PER_SEC;
  let subsec_nanos = (rounded_nanos % NANOS_PER_SEC) as u32;
  match u64::try_from(secs) {
    | Ok(secs) => Duration::new(secs, subsec_nanos),
    | Err(_) => Duration::MAX,
  }
}
