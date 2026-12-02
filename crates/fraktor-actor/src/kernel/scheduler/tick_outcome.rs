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

//! Result of advancing [`LightArrayRevolverScheduler`](super::LightArrayRevolverScheduler)
//! by one step.

use core::time::Duration;

/// Outcome of a single [`LightArrayRevolverScheduler::next_tick`](super::LightArrayRevolverScheduler::next_tick)
/// call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(not(test), allow(dead_code))] // Consumed by RevolverSchedulerDriver in Slice C.
pub(crate) enum TickOutcome {
  /// Pending queue was ingested and the next tick lies `Duration` in the future.
  Sleep(Duration),
  /// One wheel bucket was processed and the tick counter advanced by one.
  Advanced,
  /// The scheduler has been closed and no further ticks will run.
  Stopped,
}
