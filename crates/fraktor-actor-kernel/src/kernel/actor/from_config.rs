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

//! The router a recipe takes from its deployment section.

use alloc::string::String;

/// Marks a recipe as a router whose kind, routees, and size come from
/// the deployment section of the path it is created at.
///
/// Mirrors `org.apache.pekko.routing.FromConfig`, narrowed, as
/// [`RouterConfig`](crate::kernel::actor::RouterConfig) is, to the
/// dispatcher of the router head. A creation through
/// [`Props::with_from_config`](crate::kernel::actor::Props::with_from_config)
/// takes the section's router; with no section, or a `from-code` one, the
/// creation is refused with a `ConfigurationException`.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct FromConfig {
  /// The dispatcher of the router head, when one is named. A section
  /// router replaces it with the default dispatcher, as the original's
  /// section routers do not read one.
  pub router_dispatcher: Option<String>,
}
