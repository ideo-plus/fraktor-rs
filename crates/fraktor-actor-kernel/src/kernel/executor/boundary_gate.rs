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

#[cfg(feature = "blocking-api")]
use crate::kernel::actor_system::WaitDrivers;
#[cfg(feature = "blocking-api")]
use crate::kernel::executor::ActorTree;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;
#[cfg(feature = "blocking-api")]
use crate::kernel::sync::Weak;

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
  /// The contexts whose blocking waits may drive the system, so that a wait
  /// for a reply from a handle behind the gate (a guardian, or a path that
  /// resolved to no actor) finds them.
  #[cfg(feature = "blocking-api")]
  wait_drivers: Option<Arc<WaitDrivers>>,
  /// The actor tree of the gate's system, where an ask sent through the
  /// gate registers its reply address under `/temp`.
  #[cfg(feature = "blocking-api")]
  tree: Weak<ActorTree>,
}

impl BoundaryGate {
  /// Creates a gate that reads `closed`, the flag the system raises when it
  /// terminates.
  pub(crate) const fn new(closed: Arc<AtomicBool>) -> Self {
    Self {
      closed,
      #[cfg(feature = "blocking-api")]
      wait_drivers: None,
      #[cfg(feature = "blocking-api")]
      tree: Weak::new(),
    }
  }

  /// The gate, knowing the actor tree of its system.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn with_actor_tree(mut self, tree: Weak<ActorTree>) -> Self {
    self.tree = tree;
    self
  }

  /// Returns the actor tree of the gate's system while the system lives.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn actor_tree(&self) -> Option<Arc<ActorTree>> {
    self.tree.upgrade()
  }

  /// The gate, knowing the contexts whose blocking waits may drive its
  /// system.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn with_wait_drivers(mut self, wait_drivers: Arc<WaitDrivers>) -> Self {
    self.wait_drivers = Some(wait_drivers);
    self
  }

  /// Returns the contexts whose blocking waits may drive the gate's system.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn wait_drivers(&self) -> Option<Arc<WaitDrivers>> {
    self.wait_drivers.clone()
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
