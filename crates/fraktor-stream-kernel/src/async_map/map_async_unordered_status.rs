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

//! A read-only view of a `mapAsyncUnordered` stage (`MapAsyncUnordered.Logic.toString`).

use crate::kernel::sync::{Arc, LockCell};

/// What a `mapAsyncUnordered` stage holds: its running futures and its buffered results.
#[derive(Clone)]
pub struct MapAsyncUnorderedStatus {
  counts: Arc<LockCell<(usize, usize)>>,
}

impl MapAsyncUnorderedStatus {
  pub(crate) fn new() -> Self {
    Self { counts: Arc::new(LockCell::new((0, 0))) }
  }

  pub(crate) fn record(&self, in_flight: usize, buffered: usize) {
    self.counts.with(|counts| *counts = (in_flight, buffered));
  }

  /// Returns the number of futures that have not completed (`inFlight`).
  #[must_use]
  pub fn in_flight(&self) -> usize {
    self.counts.with(|counts| counts.0)
  }

  /// Returns the number of completed results waiting for demand (`buffer.used`).
  #[must_use]
  pub fn buffered(&self) -> usize {
    self.counts.with(|counts| counts.1)
  }

  /// Returns the number of elements the stage holds (`todo`).
  #[must_use]
  pub fn held(&self) -> usize {
    self.counts.with(|counts| counts.0 + counts.1)
  }
}
