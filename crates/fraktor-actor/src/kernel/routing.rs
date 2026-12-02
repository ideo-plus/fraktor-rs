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

//! Message routing logic, routees, and pool router primitives.
//!
//! Mirrors the core types of `org.apache.pekko.routing`.

mod broadcast;
mod broadcast_routing_logic;
mod random_routing_logic;
mod round_robin_routing_logic;
mod routed_endpoint;
mod routee;
mod router;
mod routing_logic;
mod smallest_mailbox_routing_logic;

pub use broadcast::Broadcast;
pub use broadcast_routing_logic::BroadcastRoutingLogic;
pub use random_routing_logic::RandomRoutingLogic;
pub use round_robin_routing_logic::RoundRobinRoutingLogic;
pub(crate) use routed_endpoint::RoutedEndpoint;
pub use routee::Routee;
pub use router::Router;
pub use routing_logic::RoutingLogic;
pub use smallest_mailbox_routing_logic::SmallestMailboxRoutingLogic;
