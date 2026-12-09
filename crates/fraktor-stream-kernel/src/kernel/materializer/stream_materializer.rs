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

//! Stage 1 single-island stream materializer (`SystemMaterializer.scala`).

use core::any::Any;

use super::RetainedRegistry;
use crate::kernel::{
  attributes::StreamAttributes,
  sync::{Arc, Weak},
};

/// Materializer configuring and owning Stage 1 active stream boundaries until termination or cancel.
pub struct StreamMaterializer {
  attributes: StreamAttributes,
  registry: Arc<RetainedRegistry>,
}

impl StreamMaterializer {
  /// Creates a materializer with explicit `attributes`.
  #[must_use]
  pub fn new(attributes: StreamAttributes) -> Self {
    Self { attributes, registry: Arc::new(RetainedRegistry::new()) }
  }

  /// Creates a materializer with Pekko v2.0.0 default attributes.
  #[must_use]
  pub fn defaults() -> Self {
    Self::new(StreamAttributes::defaults())
  }

  /// Returns the effective [`StreamAttributes`].
  #[must_use]
  pub const fn attributes(&self) -> &StreamAttributes {
    &self.attributes
  }

  /// Returns the number of currently active boundaries retained by this materializer.
  #[must_use]
  pub fn retained_count(&self) -> usize {
    self.registry.len()
  }

  /// Retains `resource` until released via the returned `(Weak<RetainedRegistry>, token)` or drop.
  pub(crate) fn retain(&self, resource: Arc<dyn Any + Send + Sync>) -> (Weak<RetainedRegistry>, u64) {
    let token = self.registry.retain(resource);
    (Arc::downgrade(&self.registry), token)
  }
}

impl Default for StreamMaterializer {
  fn default() -> Self {
    Self::defaults()
  }
}
