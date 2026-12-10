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

//! A type-erased `watch_with` message envelope with panic-safe value equality.

use alloc::boxed::Box;
use core::any::Any;

use crate::internal::adapter::{CarriedMessage, LentMessage};

/// Carries a type-erased `watch_with` message through the kernel while
/// preserving typed `PartialEq` semantics for `checkWatchingSame`.
///
/// Uses [`CarriedMessage`] and [`LentMessage`] so comparing two envelopes
/// never holds a lock during the comparator and always restores both payloads
/// even if the comparator panics. Two empty (already-consumed) envelopes never
/// compare equal.
use core::ptr;
pub(crate) struct ErasedWatchMessage {
  payload: CarriedMessage<Box<dyn Any + Send>>,
  eq_fn: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool,
}

impl ErasedWatchMessage {
  pub(crate) fn new(payload: Box<dyn Any + Send>, eq_fn: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool) -> Self {
    Self { payload: CarriedMessage::new(payload), eq_fn }
  }

  pub(crate) fn take(&self) -> Option<Box<dyn Any + Send>> {
    self.payload.take()
  }
}

impl PartialEq for ErasedWatchMessage {
  fn eq(&self, other: &Self) -> bool {
    if ptr::eq(self, other) {
      return true;
    }
    let mine = LentMessage::lend(&self.payload);
    let theirs = LentMessage::lend(&other.payload);
    match (mine.message(), theirs.message()) {
      | (Some(left), Some(right)) => (self.eq_fn)(&**left, &**right),
      | _ => false,
    }
  }
}
