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

//! The library's own check before it posts to a system's shard boundary.

use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;

/// Whether a system still hands envelopes to the shard boundary it was
/// created with.
///
/// The gate closes when the system terminates, before the system asks the
/// boundary to close. A handle of a terminated system then drops what it
/// would post, whatever the boundary's own `close` did: a custom boundary
/// whose `close` panics would otherwise keep the envelopes, and the handles
/// in them, with no driver left to take them. Pekko sends a message for a
/// terminated system to dead letters and keeps nothing.
#[derive(Clone)]
pub(crate) struct BoundaryGate {
  closed: Arc<AtomicBool>,
}

impl BoundaryGate {
  /// Creates a gate that reads `closed`, the flag the system raises when it
  /// terminates.
  pub(crate) const fn new(closed: Arc<AtomicBool>) -> Self {
    Self { closed }
  }

  /// Posts `envelope` to `boundary` while the system runs, and drops it once
  /// the system has terminated.
  pub(crate) fn post(&self, boundary: &dyn ShardBoundary, envelope: Envelope) {
    if self.closed.load(Ordering::SeqCst) {
      drop(envelope);
      return;
    }
    boundary.post(envelope);
  }
}
