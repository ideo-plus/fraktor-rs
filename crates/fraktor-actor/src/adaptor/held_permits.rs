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

//! The record of the execution permits a thread holds.
//!
//! A call into a system takes the system's permit for its duration
//! (`Executor::lend`) and records it here. A call made deeper in the same
//! call stack, as an actor's `receive` does when it calls back into its
//! system, finds the record and reuses the permit instead of being refused
//! as a concurrent use (#688). The record holds only the identity of each
//! permit: the executor itself is lent as a shared reference. It is a
//! thread local, so it lives in the adaptor: the kernel cannot use the
//! standard library. A `no_std` build has no record: it tells execution
//! contexts apart by the one the boundary names instead (#689).

use std::cell::RefCell;

use crate::kernel::executor::GatedExecutor;

thread_local! {
  /// The permits this thread holds, innermost last, named by the address
  /// of the executor they guard.
  static HELD_PERMITS: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
}

fn identity(gate: &GatedExecutor) -> usize {
  core::ptr::from_ref(gate) as usize
}

/// Records one permit in the thread's record for as long as it is held,
/// and removes it on return or unwind.
pub(crate) struct HeldPermit;

impl HeldPermit {
  pub(crate) fn register(gate: &GatedExecutor) -> Self {
    HELD_PERMITS.with(|held| held.borrow_mut().push(identity(gate)));
    Self
  }
}

impl Drop for HeldPermit {
  fn drop(&mut self) {
    HELD_PERMITS.with(|held| {
      held.borrow_mut().pop();
    });
  }
}

/// Returns whether this thread holds the permit of `gate` further out on
/// its call stack.
pub(crate) fn holds_permit(gate: &GatedExecutor) -> bool {
  let wanted = identity(gate);
  HELD_PERMITS.with(|held| held.borrow().contains(&wanted))
}

/// Returns whether this thread holds no permit of any system.
pub(crate) fn holds_no_permit() -> bool {
  HELD_PERMITS.with(|held| held.borrow().is_empty())
}

/// Returns no execution context: a `std` build ignores the one the boundary
/// names (`ShardBoundary::reentry_context_id`) and never reads it, since
/// the record above tells threads apart (#688). A boundary that names one
/// context for every thread therefore cannot let another thread through.
pub(crate) fn declared_context(_declare: impl FnOnce() -> Option<usize>) -> Option<usize> {
  None
}
