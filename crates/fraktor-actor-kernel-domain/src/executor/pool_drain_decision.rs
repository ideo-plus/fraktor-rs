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

//! Pure decision for draining pool-backed internal tasks and deferred
//! termination completions before `terminate_and_run` returns (#2242).

/// Action chosen when deciding whether pool-backed draining has reached a true
/// idle state.
///
/// Mirrors `decidePoolDrain` in `crates/fraktor-actor/specs/pool_drain_idle.qnt`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolDrainDecision {
  /// At least one internal task is still queued; pop and run it before
  /// re-entering the executor.
  DrainQueued,
  /// The queue is empty, but at least one other worker thread is still running
  /// a popped internal task or deferred termination completion; wait without
  /// holding the system permit and re-check.
  WaitForWorkers,
  /// The queue is empty and no other worker is in-flight; draining is idle.
  Idle,
}

impl PoolDrainDecision {
  /// Decides whether pool-backed draining should drain queued tasks, wait for
  /// in-flight workers, or finish as idle.
  ///
  /// - `queue_empty`: whether the internal task queue currently holds no tasks.
  /// - `in_flight_workers`: number of other worker contexts executing popped
  ///   internal tasks.
  /// - `deferred_completions`: number of other worker contexts finishing
  ///   deferred termination callbacks / completion publication outside the
  ///   system permit.
  #[must_use]
  pub const fn decide(queue_empty: bool, in_flight_workers: usize, deferred_completions: usize) -> Self {
    if !queue_empty {
      Self::DrainQueued
    } else if in_flight_workers > 0 || deferred_completions > 0 {
      Self::WaitForWorkers
    } else {
      Self::Idle
    }
  }
}
