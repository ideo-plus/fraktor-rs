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

//! Whether this thread is inside a kernel lock section, for the tests that
//! check a value is dropped outside every lock (#401).

use std::cell::Cell;

std::thread_local! {
  static LOCK_DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// Marks one kernel lock section on this thread while it runs.
///
/// The tests that check a value is dropped outside every lock read
/// [`inside_lock`] from a probe's `Drop`.
pub(crate) struct LockDepthGuard;

impl Drop for LockDepthGuard {
  fn drop(&mut self) {
    LOCK_DEPTH.with(|depth| depth.set(depth.get() - 1));
  }
}

/// Returns whether this thread is inside a kernel lock section.
pub(crate) fn inside_lock() -> bool {
  LOCK_DEPTH.with(|depth| depth.get() > 0)
}

/// Enters one kernel lock section on this thread until the guard drops.
pub(crate) fn mark_lock() -> LockDepthGuard {
  LOCK_DEPTH.with(|depth| depth.set(depth.get() + 1));
  LockDepthGuard
}
