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

//! The router configuration a recipe can carry, as verification sees it.

use crate::kernel::actor::PoolKind;

/// A router configuration, as the verification rules see it: a pool,
/// the number of routees, and the dispatcher of the router head.
///
/// Mirrors `org.apache.pekko.routing.RouterConfig` narrowed to what
/// verification reads. The dispatcher of the routees is the recipe's
/// own dispatcher (`Props::with_dispatcher`); the head's dispatcher is
/// `router_dispatcher`, which is what the original's pool
/// `withDispatcher` sets in the ported cases.
///
/// Broadcast, RoundRobin, Random, SmallestMailbox, and ScatterGatherFirstCompleted
/// pools create child routees when the router starts.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct RouterConfig {
  /// The routing strategy for the pool.
  pub pool: PoolKind,
  /// The initial number of routees in the pool.
  pub nr_of_instances: usize,
  /// The dispatcher of the router head, when one is named.
  pub router_dispatcher: Option<alloc::string::String>,
}
