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

//! Revolving hashed-wheel state machine for [`LightArrayRevolverScheduler`](super::LightArrayRevolverScheduler).

use alloc::collections::VecDeque;
use alloc::vec::Vec;

use super::{Cancellable, TaskHolder};
use crate::kernel::sync::Arc;

/// Pure `no_std + alloc` revolving wheel state.
///
/// Mirrors the wheel array, `tick`, `totalTick`, `checkQueue`, `executeBucket`,
/// and `clearAll` mechanics of Pekko's `LightArrayRevolverScheduler`.
pub(crate) struct WheelState {
  start_nanos: Option<i64>,
  tick_nanos: i64,
  wheel_mask: usize,
  tick: i32,
  total_tick: i64,
  wheel: Vec<VecDeque<Arc<TaskHolder>>>,
  spare_queue: VecDeque<Arc<TaskHolder>>,
}

impl WheelState {
  /// Creates a wheel with `wheel_size` buckets (must be a power of two).
  /// When `start_nanos` is `None`, the origin is captured lazily on first use.
  pub(crate) fn new(wheel_size: usize, tick_nanos: i64, start_nanos: Option<i64>, start_tick: i32) -> Self {
    let mut wheel = Vec::with_capacity(wheel_size);
    for _ in 0..wheel_size {
      wheel.push(VecDeque::new());
    }
    Self {
      start_nanos,
      tick_nanos,
      wheel_mask: wheel_size - 1,
      tick: start_tick,
      total_tick: i64::from(start_tick),
      wheel,
      spare_queue: VecDeque::new(),
    }
  }

  /// Ensures `start_nanos` is initialized, capturing `now_nanos` on first use.
  pub(crate) fn ensure_started(&mut self, now_nanos: i64) -> i64 {
    *self.start_nanos.get_or_insert(now_nanos)
  }

  /// Returns the number of wheel buckets.
  #[cfg(any(test, feature = "test-support"))]
  pub(crate) fn wheel_size(&self) -> usize {
    self.wheel.len()
  }

  /// Returns the current 32-bit tick counter.
  #[cfg(any(test, feature = "test-support"))]
  pub(crate) fn current_tick(&self) -> i32 {
    self.tick
  }

  /// Keeps the elapsed time of the shared wheel origin across a clock switch.
  pub(crate) fn rebase_clock(&mut self, previous_now_nanos: i64, installed_now_nanos: i64) {
    if let Some(start) = &mut self.start_nanos {
      let elapsed = previous_now_nanos.wrapping_sub(*start);
      *start = installed_now_nanos.wrapping_sub(elapsed);
    }
  }

  /// Computes `start + (total_tick * tick_nanos) - now` using wrapping 64-bit
  /// arithmetic so clock wrap-around behaves identically to Pekko.
  pub(crate) fn sleep_time_nanos(&mut self, now_nanos: i64) -> i64 {
    let start = self.ensure_started(now_nanos);
    start.wrapping_add(self.total_tick.wrapping_mul(self.tick_nanos)).wrapping_sub(now_nanos)
  }

  /// Moves all tasks from `pending` into the wheel buckets and returns any
  /// tasks whose `ticks == 0` for immediate execution outside the lock.
  pub(crate) fn ingest_queue(
    &mut self,
    pending: &mut VecDeque<Arc<TaskHolder>>,
    now_nanos: i64,
  ) -> Vec<Arc<TaskHolder>> {
    let start = self.ensure_started(now_nanos);
    let mut immediate = Vec::new();
    let elapsed = i128::from(now_nanos.wrapping_sub(start));
    let tick_nanos = i128::from(self.tick_nanos);

    while let Some(holder) = pending.pop_front() {
      let ticks = holder.ticks();
      if ticks == 0 {
        immediate.push(holder);
      } else {
        let future_tick = ((elapsed + i128::from(ticks) * tick_nanos + tick_nanos - 1) / tick_nanos) as i32;
        let offset = future_tick.wrapping_sub(self.tick);
        let bucket = (future_tick as usize) & self.wheel_mask;
        holder.set_ticks(offset);
        self.wheel[bucket].push_back(holder);
      }
    }

    immediate
  }

  /// Processes the current bucket, deferring tasks with remaining rounds
  /// (`ticks >= wheel_size`), advancing `tick` and `total_tick`, and returning
  /// the due and cancelled tasks to execute or drop outside the lock.
  pub(crate) fn advance_bucket(&mut self) -> Vec<Arc<TaskHolder>> {
    let wheel_size = self.wheel.len() as i32;
    let bucket = (self.tick as usize) & self.wheel_mask;
    let mut tasks = core::mem::take(&mut self.wheel[bucket]);
    let mut put_back = core::mem::take(&mut self.spare_queue);
    let mut due = Vec::new();

    while let Some(holder) = tasks.pop_front() {
      let remaining = holder.ticks();
      if remaining >= wheel_size && !holder.is_cancelled() {
        holder.set_ticks(remaining - wheel_size);
        put_back.push_back(holder);
      } else {
        due.push(holder);
      }
    }

    self.wheel[bucket] = put_back;
    self.spare_queue = tasks;
    self.tick = self.tick.wrapping_add(1);
    self.total_tick = self.total_tick.wrapping_add(1);
    due
  }

  /// Moves an empty wheel to the tick that replaying its due buckets one by
  /// one would leave it at, without the replay: with no task in any bucket,
  /// each of those steps only counts a tick. A wheel that holds a task is
  /// left alone, so its tasks still run bucket by bucket.
  pub(crate) fn skip_empty_ticks(&mut self, now_nanos: i64) {
    if self.has_tasks() {
      return;
    }
    let start = self.ensure_started(now_nanos);
    let elapsed = now_nanos.wrapping_sub(start);
    if elapsed < 0 {
      return;
    }
    // `next_tick` advances while `start + total_tick * tick_nanos <= now`.
    let caught_up = elapsed / self.tick_nanos + 1;
    let behind = caught_up.wrapping_sub(self.total_tick);
    if behind > 0 {
      self.total_tick = caught_up;
      self.tick = self.tick.wrapping_add(behind as i32);
    }
  }

  /// Returns whether a task waits in a bucket or in the spare queue.
  pub(crate) fn has_tasks(&self) -> bool {
    !self.spare_queue.is_empty() || self.wheel.iter().any(|bucket| !bucket.is_empty())
  }

  /// Drains every wheel bucket followed by `pending`, returning all remaining
  /// task holders in wheel-then-queue order.
  pub(crate) fn clear_all(&mut self, pending: &mut VecDeque<Arc<TaskHolder>>) -> Vec<Arc<TaskHolder>> {
    let mut drained = Vec::new();
    for bucket in &mut self.wheel {
      drained.extend(bucket.drain(..));
    }
    drained.extend(pending.drain(..));
    drained
  }
}
