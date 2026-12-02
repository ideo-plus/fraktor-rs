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

//! An atomic wrapper around a swappable [`Cancellable`] handle.

use portable_atomic::{AtomicBool, Ordering};
use spin::Mutex;

use super::Cancellable;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "atomic_cancellable_test.rs"]
mod tests;

struct SlotState {
  current: Option<Arc<dyn Cancellable>>,
  swapped: bool,
}

/// A [`Cancellable`] whose inner handle can be swapped atomically for repeated
/// scheduling.
///
/// Mirrors `org.apache.pekko.actor.AtomicCancellable`. Calling [`cancel`]
/// transitions the wrapper once from active to cancelled, forwards cancellation
/// to the current inner handle outside the lock, and returns the inner handle's
/// cancellation result (or `false` if already cancelled). Any [`swap`] after
/// cancellation immediately cancels the incoming handle.
///
/// [`cancel`]: Cancellable::cancel
/// [`swap`]: Self::swap
pub struct AtomicCancellable {
  slot: Mutex<SlotState>,
  cancelled: AtomicBool,
}

impl AtomicCancellable {
  /// Creates an active wrapper holding `initial`.
  pub fn new(initial: Arc<dyn Cancellable>) -> Self {
    Self { slot: Mutex::new(SlotState { current: Some(initial), swapped: false }), cancelled: AtomicBool::new(false) }
  }

  /// Replaces the active inner handle with `next`, or immediately cancels
  /// `next` if this wrapper has already been cancelled.
  pub fn swap(&self, next: Arc<dyn Cancellable>) {
    let mut replaced = None;
    let cancel_incoming = {
      let mut guard = self.slot.lock();
      if let Some(current) = guard.current.as_mut() {
        replaced = Some(core::mem::replace(current, next));
        guard.swapped = true;
        None
      } else {
        Some(next)
      }
    };
    drop(replaced);
    if let Some(incoming) = cancel_incoming {
      incoming.cancel();
    }
  }

  /// Installs the first scheduled handle only if no subsequent iteration has
  /// already swapped in a newer handle; cancels `next` if already cancelled.
  pub(crate) fn swap_if_unswapped(&self, next: Arc<dyn Cancellable>) {
    let mut replaced = None;
    let cancel_incoming = {
      let mut guard = self.slot.lock();
      if guard.current.is_none() {
        Some(next)
      } else if !guard.swapped {
        if let Some(current) = guard.current.as_mut() {
          replaced = Some(core::mem::replace(current, next));
          guard.swapped = true;
        }
        None
      } else {
        replaced = Some(next);
        None
      }
    };
    drop(replaced);
    if let Some(incoming) = cancel_incoming {
      incoming.cancel();
    }
  }
}

impl Cancellable for AtomicCancellable {
  fn cancel(&self) -> bool {
    let previous = {
      let mut guard = self.slot.lock();
      let taken = guard.current.take();
      if taken.is_some() {
        self.cancelled.store(true, Ordering::Release);
      }
      taken
    };
    previous.is_some_and(|inner| inner.cancel())
  }

  fn is_cancelled(&self) -> bool {
    self.cancelled.load(Ordering::Acquire)
  }
}
