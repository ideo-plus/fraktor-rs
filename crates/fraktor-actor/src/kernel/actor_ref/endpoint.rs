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

//! Where a handle sends its messages.

use crate::kernel::actor_ref::ActorRef;
use crate::kernel::dispatch::{Mailbox, SystemMessage};
use crate::kernel::executor::ActorCell;
use crate::kernel::executor::BoundaryGate;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::executor::SharedTables;
use crate::kernel::message::Envelope;
use crate::kernel::routing::{RoutedEndpoint, ScatterGatherRoutees};
use crate::kernel::sync::{Arc, Weak};

/// System-message handler attached to a boundary-backed handle (function
/// reference, guardian, or temporary ask replier).
pub(crate) type SystemRoute = Arc<dyn Fn(SystemMessage, ActorRef) + Send + Sync>;

/// A shard boundary paired with a system-message route (function references,
/// guardians, and temporary ask repliers).
pub(crate) struct RoutedBoundary {
  pub(crate) boundary: Arc<dyn ShardBoundary>,
  pub(crate) system_route: SystemRoute,
  /// The system's gate, when the boundary is the one the system was created
  /// with (a guardian).
  pub(crate) gate: Option<BoundaryGate>,
}

impl RoutedBoundary {
  /// Posts `envelope` to the boundary, through the system's gate when the
  /// handle has one.
  pub(crate) fn post(&self, envelope: Envelope) {
    match &self.gate {
      | Some(gate) => gate.post(&*self.boundary, envelope),
      | None => self.boundary.post(envelope),
    }
  }
}

/// The boundary a system was created with, behind the system's gate: the
/// endpoint of a path that resolved to no actor, whose sends stop reaching
/// the boundary once the system has terminated.
pub(crate) struct GatedBoundary {
  pub(crate) boundary: Arc<dyn ShardBoundary>,
  pub(crate) gate: BoundaryGate,
}

pub(crate) struct DeadLettersEndpoint {
  pub(crate) boundary: Arc<dyn ShardBoundary>,
  pub(crate) owner: Arc<spin::Once<Weak<SharedTables>>>,
}

/// Where the messages of one handle go.
pub(crate) enum Endpoint {
  /// The mailbox of an actor with a cell: a message goes straight onto its
  /// queue, as in Pekko, where an `ActorRef` reaches its `ActorCell`'s
  /// mailbox.
  Mailbox(Arc<Mailbox<ActorCell>>),
  /// A shard boundary without a system-message route: a no-op handle or a
  /// path that resolved to no actor.
  Boundary(Arc<dyn ShardBoundary>),
  /// The boundary the system was created with, behind the system's gate,
  /// without a system-message route: a path that resolved to no actor.
  GatedBoundary(Arc<GatedBoundary>),
  /// A shard boundary with a system-message route: a function reference, a
  /// guardian, or a temporary ask replier.
  RoutedBoundary(Arc<RoutedBoundary>),
  /// The dead letters boundary, with a weak link to its system's deadlines.
  DeadLetters(Arc<DeadLettersEndpoint>),
  /// A pool router endpoint: management messages go to the head mailbox and
  /// normal messages route directly to routees.
  Routed(Arc<RoutedEndpoint>),
  /// A selected scatter-gather delivery, carried by a routee handle.
  ScatterGather(Arc<ScatterGatherRoutees>),
}

impl Endpoint {
  /// Returns the underlying shard boundary when this endpoint posts to one.
  pub(crate) fn boundary_ref(&self) -> Option<&Arc<dyn ShardBoundary>> {
    match self {
      | Self::Boundary(boundary) => Some(boundary),
      | Self::GatedBoundary(gated) => Some(&gated.boundary),
      | Self::RoutedBoundary(routed) => Some(&routed.boundary),
      | Self::DeadLetters(dead_letters) => Some(&dead_letters.boundary),
      | Self::Mailbox(_) | Self::Routed(_) | Self::ScatterGather(_) => None,
    }
  }

  /// Returns the system's gate this endpoint posts through, when it has one.
  pub(crate) fn gate(&self) -> Option<&BoundaryGate> {
    match self {
      | Self::GatedBoundary(gated) => Some(&gated.gate),
      | Self::RoutedBoundary(routed) => routed.gate.as_ref(),
      | Self::Mailbox(_) | Self::Boundary(_) | Self::DeadLetters(_) | Self::Routed(_) | Self::ScatterGather(_) => None,
    }
  }

  /// Returns whether `self` and `other` send to the same place.
  pub(crate) fn same_as(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Mailbox(mine), Self::Mailbox(theirs)) => Arc::ptr_eq(mine, theirs),
      | (Self::Routed(mine), Self::Routed(theirs)) => Arc::ptr_eq(mine, theirs),
      | (Self::ScatterGather(mine), Self::ScatterGather(theirs)) => Arc::ptr_eq(mine, theirs),
      | _ => match (self.boundary_ref(), other.boundary_ref()) {
        | (Some(mine), Some(theirs)) => Arc::ptr_eq(mine, theirs),
        | _ => false,
      },
    }
  }
}

// Written by hand, so that a test can count the clones.
impl Clone for Endpoint {
  fn clone(&self) -> Self {
    // syn-check: allow(tests-location) -- 所有権モデルの条件1の数え上げ（設計 §11.11.7、オーナー許可 2026-11-27）
    #[cfg(test)]
    if self.boundary_ref().is_some() {
      crate::kernel::sync::counts::count_boundary_endpoint();
    }
    match self {
      | Self::Mailbox(mailbox) => {
        // syn-check: allow(tests-location) -- 所有権モデルの条件1の数え上げ（設計 §11.11.7、オーナー許可 2026-11-27）
        #[cfg(test)]
        crate::kernel::sync::counts::count_mailbox_endpoint();
        Self::Mailbox(Arc::clone(mailbox))
      },
      | Self::Boundary(boundary) => Self::Boundary(Arc::clone(boundary)),
      | Self::GatedBoundary(gated) => Self::GatedBoundary(Arc::clone(gated)),
      | Self::RoutedBoundary(routed) => Self::RoutedBoundary(Arc::clone(routed)),
      | Self::DeadLetters(dead_letters) => Self::DeadLetters(Arc::clone(dead_letters)),
      | Self::Routed(routed) => {
        // syn-check: allow(tests-location) -- 所有権モデルの条件1の数え上げ（設計 §11.11.7、オーナー許可 2026-11-27）
        #[cfg(test)]
        crate::kernel::sync::counts::count_routed_endpoint();
        Self::Routed(Arc::clone(routed))
      },
      | Self::ScatterGather(routees) => Self::ScatterGather(Arc::clone(routees)),
    }
  }
}
