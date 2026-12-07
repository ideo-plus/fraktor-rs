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

use core::time::Duration;

use crate::kernel::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::address::Address;
use crate::kernel::message::Message;
use crate::kernel::routing::{Routee, RoutingLogic, ScatterGatherRoutees};

#[cfg(test)]
#[path = "scatter_gather_first_completed_routing_logic_test.rs"]
mod tests;

/// Asks all routees and pipes the first completed result to the original sender.
///
/// Mirrors `org.apache.pekko.routing.ScatterGatherFirstCompletedRoutingLogic`.
/// Use [`Router::route`](crate::kernel::routing::Router::route) with the actor
/// system's dead letters to supply the clock for a standalone router.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScatterGatherFirstCompletedRoutingLogic {
  within: Duration,
}

impl ScatterGatherFirstCompletedRoutingLogic {
  /// Creates a routing logic with the given time limit for each routee's ask.
  pub const fn new(within: Duration) -> Self {
    Self { within }
  }

  /// Returns the time limit for each routee's ask.
  pub const fn within(&self) -> Duration {
    self.within
  }
}

impl RoutingLogic for ScatterGatherFirstCompletedRoutingLogic {
  fn select(&self, _message: &Message, routees: &[Routee]) -> Routee {
    let path = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "scatter-gather")));
    Routee::ActorRef(ActorRef::for_scatter_gather(path, ScatterGatherRoutees::new(routees.to_vec(), self.within)))
  }
}
