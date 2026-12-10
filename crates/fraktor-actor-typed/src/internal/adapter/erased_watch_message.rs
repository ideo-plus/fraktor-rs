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

//! A type-erased `watch_with` message envelope with value equality.

use alloc::boxed::Box;
use core::any::Any;

use spin::Mutex;

/// Carries a type-erased `watch_with` message through the kernel while
/// preserving typed `PartialEq` semantics for `checkWatchingSame`.
pub(crate) struct ErasedWatchMessage {
  payload: Mutex<Option<Box<dyn Any + Send>>>,
  eq_fn: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool,
}

impl ErasedWatchMessage {
  pub(crate) fn new(payload: Box<dyn Any + Send>, eq_fn: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool) -> Self {
    Self { payload: Mutex::new(Some(payload)), eq_fn }
  }

  pub(crate) fn take(&self) -> Option<Box<dyn Any + Send>> {
    self.payload.lock().take()
  }
}

impl PartialEq for ErasedWatchMessage {
  fn eq(&self, other: &Self) -> bool {
    if core::ptr::eq(self, other) {
      return true;
    }
    let left = self.payload.lock().take();
    let right = other.payload.lock().take();
    let equal = match (&left, &right) {
      | (Some(l), Some(r)) => (self.eq_fn)(&**l, &**r),
      | (None, None) => true,
      | _ => false,
    };
    let prev_left = core::mem::replace(&mut *self.payload.lock(), left);
    drop(prev_left);
    let prev_right = core::mem::replace(&mut *other.payload.lock(), right);
    drop(prev_right);
    equal
  }
}
