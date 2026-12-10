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

//! Group router configuration carried by a [`Props`](crate::kernel::actor::Props).

use alloc::string::String;
use alloc::vec::Vec;

use crate::kernel::actor::deploy::GroupKind;
use crate::kernel::routing::ConsistentHashMapping;

/// Configuration for a group router that routes to pre-existing external actors
/// addressed by path.
///
/// Mirrors `org.apache.pekko.routing.Group`: routees are resolved via
/// [`ActorSelection`](crate::kernel::actor::ActorSelection) and are not watched
/// by the router head.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct GroupRouterConfig {
  /// The routing strategy of the group.
  pub kind: GroupKind,
  /// Paths of the external routee actors.
  pub paths: Vec<String>,
  /// The dispatcher of the router head, when one is named.
  pub router_dispatcher: Option<String>,
  hash_mapping: Option<ConsistentHashMapping>,
}

impl GroupRouterConfig {
  /// Creates a group router configuration with `kind` and routee `paths`.
  #[must_use]
  pub fn new(kind: GroupKind, paths: Vec<String>) -> Self {
    Self { kind, paths, router_dispatcher: None, hash_mapping: None }
  }

  /// Returns a copy of this configuration whose head runs on `dispatcher`.
  #[must_use]
  pub fn with_router_dispatcher(mut self, dispatcher: impl Into<String>) -> Self {
    self.router_dispatcher = Some(dispatcher.into());
    self
  }

  /// Returns a copy of this configuration with `hash_mapping` for consistent
  /// hashing groups.
  ///
  /// Mirrors `ConsistentHashingGroup.hashMapping` / `withHashMapper`.
  #[must_use]
  pub fn with_hash_mapping(mut self, hash_mapping: ConsistentHashMapping) -> Self {
    self.hash_mapping = Some(hash_mapping);
    self
  }

  /// Returns the consistent hash mapping, when one is set.
  #[must_use]
  pub fn hash_mapping(&self) -> Option<&ConsistentHashMapping> {
    self.hash_mapping.as_ref()
  }
}
