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

//! The std lock for the kernel's lock port.

use std::sync::Mutex;

use fraktor_actor_port::sync::{LockFactory, RawLock};

#[cfg(test)]
#[path = "sync_test.rs"]
mod tests;

/// Makes locks on `std::sync::Mutex`, which put a waiting thread to sleep.
///
/// A thread pool with more threads than cores needs a lock like this: a
/// spinning waiter keeps the holder from running. `std::sync::Mutex` is chosen over `parking_lot` so that no
/// dependency is added. A section that unwinds poisons the mutex; the lock
/// ignores the poison, as `ChannelBoundary` does, because a section only
/// moves values and leaves nothing half done.
use std::sync::TryLockError;
#[derive(Clone, Copy, Debug, Default)]
pub struct StdLockFactory;

impl LockFactory for StdLockFactory {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(StdRawLock(Mutex::new(())))
  }
}

struct StdRawLock(Mutex<()>);

// SAFETY: `Mutex` lets one guard live at a time and runs `section` once under
// it, and it orders the sections as any mutex does. Locking it again on the
// same thread never returns (std documents a panic or a deadlock), and trying
// it there fails. The guard is dropped when `section` unwinds, which unlocks, and the
// poison that the unwind leaves is ignored.
unsafe impl RawLock for StdRawLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    let _guard = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    section();
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let _guard = match self.0.try_lock() {
      | Ok(guard) => guard,
      | Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
      | Err(TryLockError::WouldBlock) => return false,
    };
    section();
    true
  }
}
