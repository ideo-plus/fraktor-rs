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
}
