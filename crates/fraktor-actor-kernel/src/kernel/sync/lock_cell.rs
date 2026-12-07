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

//! A value that the kernel reaches only through a lock.

use alloc::boxed::Box;
use core::cell::UnsafeCell;
use core::panic::Location;
use core::ptr;

use fraktor_actor_port::sync::RawLock;
use portable_atomic::{AtomicPtr, Ordering};

use super::OwnerRecord;

#[cfg(test)]
#[path = "lock_cell_test.rs"]
mod tests;

/// A value guarded by a [`RawLock`], reached only inside [`with`](Self::with).
///
/// No user code runs inside the lock: the
/// closure gets the `&mut T` and nothing else, so it cannot reach an actor, a
/// reference or a handler. A closure only moves values in and out; a value
/// that may run user code when it is dropped, such as an envelope, is moved
/// out and dropped after `with` returns.
///
/// The cell records the execution context that holds it and where it took
/// it (#1294). A context that takes it again further in on its call stack
/// panics with the cell's name and both places, instead of waiting for
/// itself forever.
pub(crate) struct LockCell<T> {
  lock: Box<dyn RawLock>,
  owner: OwnerRecord,
  held_at: AtomicPtr<Location<'static>>,
  name: &'static str,
  value: UnsafeCell<T>,
}

// SAFETY: the value moves with the cell, so the cell is `Send` when `T` is.
unsafe impl<T: Send> Send for LockCell<T> {}
// SAFETY: every access to the value goes through `with`, which holds the lock;
// the `RawLock` contract lets one section run at a time. As with a mutex, only
// `T: Send` is needed, because the value is handed to one thread at a time.
unsafe impl<T: Send> Sync for LockCell<T> {}

impl<T> LockCell<T> {
  /// Puts `value` behind `lock`, under `name`, which a re-entry panic shows.
  pub(crate) fn new(lock: Box<dyn RawLock>, name: &'static str, value: T) -> Self {
    Self {
      lock,
      owner: OwnerRecord::new(),
      held_at: AtomicPtr::new(ptr::null_mut()),
      name,
      value: UnsafeCell::new(value),
    }
  }

  /// Runs `f` on the value while holding the lock, and returns what it returns.
  ///
  /// Calling `with` on the same cell from inside `f` panics when the
  /// execution host names the caller's context, and never returns when it
  /// does not: the lock is not re-entrant. Another context waits until the
  /// section ends.
  #[track_caller]
  #[cfg_attr(
    not(test),
    expect(
      clippy::expect_used,
      reason = "RawLock は unsafe trait の契約で区間をちょうど1回走らせるので、閉包と結果は必ずある"
    )
  )]
  pub(crate) fn with<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
    let caller = Location::caller();
    let context = OwnerRecord::caller();
    let mut f = Some(f);
    let mut result = None;
    let value = self.value.get();
    let mut section = || {
      let _mark = self.owner.mark(context);
      self.held_at.store(ptr::from_ref(caller).cast_mut(), Ordering::Relaxed);
      let f = f.take().expect("RawLock::lock runs the section only once");
      // SAFETY: the lock is held, so no other section of this cell runs and
      // no other reference to the value exists until the section ends.
      result = Some(f(unsafe { &mut *value }));
    };
    if !self.lock.try_lock(&mut section) {
      if self.owner.is_held_by(context) {
        self.reentered(caller);
      }
      self.lock.lock(&mut section);
    }
    result.expect("RawLock::lock runs the section")
  }

  /// Runs `f` on the value and returns what it returns when the lock is
  /// free now, and returns `None` at once, without running `f`, when any
  /// context holds it, the caller's own included.
  #[track_caller]
  #[cfg_attr(
    not(test),
    expect(
      clippy::expect_used,
      reason = "RawLock は unsafe trait の契約で区間をちょうど1回走らせるので、閉包と結果は必ずある"
    )
  )]
  pub(crate) fn try_with<R>(&self, f: impl FnOnce(&mut T) -> R) -> Option<R> {
    let caller = Location::caller();
    let context = OwnerRecord::caller();
    let mut f = Some(f);
    let mut result = None;
    let value = self.value.get();
    self.lock.try_lock(&mut || {
      let _mark = self.owner.mark(context);
      self.held_at.store(ptr::from_ref(caller).cast_mut(), Ordering::Relaxed);
      let f = f.take().expect("RawLock::try_lock runs the section at most once");
      // SAFETY: the lock is held, so no other section of this cell runs and
      // no other reference to the value exists until the section ends.
      result = Some(f(unsafe { &mut *value }));
    });
    result
  }

  #[cold]
  #[inline(never)]
  fn reentered(&self, caller: &Location<'_>) -> ! {
    // SAFETY: `held_at` holds null or a `&'static Location`, and only the
    // holder, which is the caller here, stores into it.
    match unsafe { self.held_at.load(Ordering::Relaxed).as_ref() } {
      | Some(held_at) => {
        panic!(
          "lock `{}` taken again at {caller} by the context that took it at {held_at} (re-entrant lock)",
          self.name
        )
      },
      | None => panic!("lock `{}` taken again at {caller} by the context that holds it (re-entrant lock)", self.name),
    }
  }
}
