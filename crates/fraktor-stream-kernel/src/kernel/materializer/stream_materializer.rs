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

use alloc::vec::Vec;
use core::any::Any;

use crate::kernel::{
  attributes::StreamAttributes,
  sync::{Arc, LockCell},
};

/// Materializer configuring and owning Stage 1 materialized stream boundaries.
pub struct StreamMaterializer {
  attributes: StreamAttributes,
  retained: LockCell<Vec<Arc<dyn Any + Send + Sync>>>,
}

impl StreamMaterializer {
  /// Creates a materializer with explicit `attributes`.
  #[must_use]
  pub fn new(attributes: StreamAttributes) -> Self {
    Self { attributes, retained: LockCell::new(Vec::new()) }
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

  /// Retains ownership of a materialized boundary until this materializer is dropped.
  pub(crate) fn retain(&self, resource: Arc<dyn Any + Send + Sync>) {
    self.retained.with(|items| items.push(resource));
  }
}

impl Default for StreamMaterializer {
  fn default() -> Self {
    Self::defaults()
  }
}

impl Drop for StreamMaterializer {
  fn drop(&mut self) {
    let items = self.retained.with(core::mem::take);
    drop(items);
  }
}
