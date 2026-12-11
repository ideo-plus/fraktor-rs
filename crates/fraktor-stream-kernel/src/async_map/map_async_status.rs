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

//! A read-only view of an ordered `mapAsync` stage (`MapAsync.Logic.toString`).

use alloc::vec::Vec;
use core::mem;

use fraktor_stream_kernel_domain::async_slots::HeadSlot;

use crate::kernel::sync::{Arc, LockCell};

/// What a `mapAsync` stage holds: one entry per buffered element, oldest first.
#[derive(Clone)]
pub struct MapAsyncStatus {
  slots: Arc<LockCell<Vec<HeadSlot>>>,
}

impl MapAsyncStatus {
  pub(crate) fn new() -> Self {
    Self { slots: Arc::new(LockCell::new(Vec::new())) }
  }

  pub(crate) fn record(&self, slots: Vec<HeadSlot>) {
    let previous = self.slots.with(|current| mem::replace(current, slots));
    drop(previous);
  }

  /// Returns the state of each buffered element, oldest first.
  #[must_use]
  pub fn slots(&self) -> Vec<HeadSlot> {
    self.slots.with(|slots| slots.clone())
  }

  /// Returns the number of buffered elements (`buffer.used`).
  #[must_use]
  pub fn held(&self) -> usize {
    self.slots.with(|slots| slots.len())
  }
}
