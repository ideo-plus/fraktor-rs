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

//! Phased-fusing stream materializer (`PhasedFusingActorMaterializer.scala:431-661`).

use alloc::{collections::BTreeMap, vec::Vec};
use core::any::Any;

use fraktor_stream_kernel_domain::traversal::{MatOpKind, MatStackDelta};
use portable_atomic::{AtomicBool, Ordering};

use super::{RetainedRegistry, StreamSnapshot};
use crate::kernel::{
  attributes::{Attributes, StreamAttributes},
  error::StreamError,
  sync::{Arc, LockCell, Weak},
  traversal::{IslandTracking, MatValue, Traversal, TraversalStep},
};

struct SnapshotRegistry {
  next_id: u64,
  entries: BTreeMap<u64, StreamSnapshot>,
}

/// Materializer configuring and owning active stream boundaries, attribute defaults,
/// shutdown lifecycle, and traversal stack evaluation.
pub struct StreamMaterializer {
  attributes: StreamAttributes,
  default_attributes: Attributes,
  registry: Arc<RetainedRegistry>,
  shutdown_flag: Arc<AtomicBool>,
  snapshots: Arc<LockCell<SnapshotRegistry>>,
}

impl StreamMaterializer {
  /// Creates a materializer with explicit [`StreamAttributes`].
  #[must_use]
  pub fn new(attributes: StreamAttributes) -> Self {
    let mut default_attributes = Attributes::defaults();
    if let Ok(buf_attr) = Attributes::input_buffer(attributes.input_buffer().initial(), attributes.input_buffer().max())
    {
      default_attributes = default_attributes.and(&buf_attr);
    }
    Self {
      attributes,
      default_attributes,
      registry: Arc::new(RetainedRegistry::new()),
      shutdown_flag: Arc::new(AtomicBool::new(false)),
      snapshots: Arc::new(LockCell::new(SnapshotRegistry { next_id: 1, entries: BTreeMap::new() })),
    }
  }

  /// Creates a materializer with explicit [`Attributes`], merged over Pekko v2.0.0 defaults
  /// (`MaterializerGuardian.scala:68-72`).
  #[must_use]
  pub fn from_attributes(attributes: Attributes) -> Self {
    let merged = Attributes::defaults().and(&attributes);
    let stream_attrs = merged.to_stream_attributes();
    Self {
      attributes: stream_attrs,
      default_attributes: merged,
      registry: Arc::new(RetainedRegistry::new()),
      shutdown_flag: Arc::new(AtomicBool::new(false)),
      snapshots: Arc::new(LockCell::new(SnapshotRegistry { next_id: 1, entries: BTreeMap::new() })),
    }
  }

  /// Creates a materializer with Pekko v2.0.0 default attributes.
  #[must_use]
  pub fn defaults() -> Self {
    Self::new(StreamAttributes::defaults())
  }

  /// Returns a derived materializer overriding default attributes with `attributes`
  /// (`Materializer.withAttributes`, `MaterializerGuardian.scala:71`).
  #[must_use]
  pub fn with_attributes(&self, attributes: Attributes) -> Self {
    let merged = self.default_attributes.and(&attributes);
    let stream_attrs = merged.to_stream_attributes();
    Self {
      attributes: stream_attrs,
      default_attributes: merged,
      registry: self.registry.clone(),
      shutdown_flag: self.shutdown_flag.clone(),
      snapshots: self.snapshots.clone(),
    }
  }

  /// Returns the effective [`StreamAttributes`].
  #[must_use]
  pub const fn attributes(&self) -> &StreamAttributes {
    &self.attributes
  }

  /// Returns the effective default [`Attributes`] stack base.
  #[must_use]
  pub const fn default_attributes(&self) -> &Attributes {
    &self.default_attributes
  }

  /// Shuts down this materializer (`PhasedFusingActorMaterializer.scala:447`).
  pub fn shutdown(&self) {
    self.shutdown_flag.store(true, Ordering::Release);
    let cleared = self.snapshots.with(|reg| core::mem::take(&mut reg.entries));
    drop(cleared);
  }

  /// Returns `true` if this materializer has been shut down (`PhasedFusingActorMaterializer.scala:450`).
  #[must_use]
  pub fn is_shutdown(&self) -> bool {
    self.shutdown_flag.load(Ordering::Acquire)
  }

  /// Returns the number of currently active boundaries retained by this materializer.
  #[must_use]
  pub fn retained_count(&self) -> usize {
    self.registry.len()
  }

  /// Registers a live [`StreamSnapshot`] for inspection via [`MaterializerState`](super::MaterializerState).
  #[must_use]
  pub fn register_stream_snapshot(&self, snapshot: StreamSnapshot) -> u64 {
    let mut pending = Some(snapshot);
    let (id, prev) = self.snapshots.with(|reg| {
      let id = reg.next_id;
      reg.next_id = reg.next_id.saturating_add(1);
      let prev = pending.take().and_then(|s| reg.entries.insert(id, s));
      (id, prev)
    });
    drop(pending);
    drop(prev);
    id
  }

  /// Removes a previously registered [`StreamSnapshot`].
  pub fn unregister_stream_snapshot(&self, id: u64) {
    let removed = self.snapshots.with(|reg| reg.entries.remove(&id));
    drop(removed);
  }

  /// Captures snapshots of all streams currently registered in this materializer.
  #[must_use]
  pub fn stream_snapshots(&self) -> Vec<StreamSnapshot> {
    self.snapshots.with(|reg| reg.entries.values().cloned().collect())
  }

  /// Executes a completed [`Traversal`] on this materializer, enforcing the shutdown guard,
  /// attribute scoping stack, island nesting, and `matValueStack` invariants
  /// (`PhasedFusingActorMaterializer.scala:475-596`).
  pub fn materialize_traversal(&self, traversal: &Traversal) -> Result<MatValue, StreamError> {
    if self.is_shutdown() {
      return Err(StreamError::from_message("IllegalStateException: Materializer has been shut down"));
    }
    let mut attr_stack = alloc::vec![self.default_attributes.clone()];
    let mut island_tracking = IslandTracking::new();
    let mut mat_stack: Vec<MatValue> = Vec::new();
    let mut depth: u32 = 0;

    for step in traversal.steps() {
      depth = self.execute_traversal_step(step, depth, &mut attr_stack, &mut island_tracking, &mut mat_stack)?;
    }

    if self.is_shutdown() {
      return Err(StreamError::from_message("IllegalStateException: Materializer shut down during materialization"));
    }
    if island_tracking.nesting_depth() != 0 || attr_stack.len() != 1 {
      return Err(StreamError::from_message("unbalanced island or attribute nesting in Traversal"));
    }
    if mat_stack.len() != 1 {
      return Err(StreamError::from_message("matValueStack must contain exactly one final materialized value"));
    }
    mat_stack.pop().ok_or_else(|| StreamError::from_message("matValueStack unexpectedly empty"))
  }

  fn execute_traversal_step(
    &self,
    step: &TraversalStep,
    depth: u32,
    attr_stack: &mut Vec<Attributes>,
    island_tracking: &mut IslandTracking,
    mat_stack: &mut Vec<MatValue>,
  ) -> Result<u32, StreamError> {
    match step {
      | TraversalStep::MaterializeAtomic { factory, .. } => {
        let next_depth = MatStackDelta::apply_delta(depth, MatOpKind::MaterializeAtomic)
          .ok_or_else(|| StreamError::from_message("matValueStack overflow"))?;
        let current_attrs = attr_stack.last().unwrap_or(&self.default_attributes);
        let value = factory(current_attrs)?;
        mat_stack.push(value);
        Ok(next_depth)
      },
      | TraversalStep::Pop => {
        let next_depth = MatStackDelta::apply_delta(depth, MatOpKind::Pop)
          .ok_or_else(|| StreamError::from_message("matValueStack underflow on Pop"))?;
        let popped = mat_stack.pop();
        drop(popped);
        Ok(next_depth)
      },
      | TraversalStep::PushNotUsed => {
        let next_depth = MatStackDelta::apply_delta(depth, MatOpKind::PushNotUsed)
          .ok_or_else(|| StreamError::from_message("matValueStack overflow on PushNotUsed"))?;
        mat_stack.push(MatValue::not_used());
        Ok(next_depth)
      },
      | TraversalStep::Transform(transform) => {
        let next_depth = MatStackDelta::apply_delta(depth, MatOpKind::Transform)
          .ok_or_else(|| StreamError::from_message("matValueStack underflow on Transform"))?;
        let top = mat_stack.pop().ok_or_else(|| StreamError::from_message("matValueStack empty on Transform"))?;
        let transformed = transform(top)?;
        mat_stack.push(transformed);
        Ok(next_depth)
      },
      | TraversalStep::Compose { combine, reverse } => {
        let next_depth = MatStackDelta::apply_delta(depth, MatOpKind::Compose)
          .ok_or_else(|| StreamError::from_message("matValueStack underflow on Compose"))?;
        let first = mat_stack.pop().ok_or_else(|| StreamError::from_message("matValueStack empty on Compose"))?;
        let second = mat_stack
          .pop()
          .ok_or_else(|| StreamError::from_message("matValueStack missing second operand on Compose"))?;
        let combined = if *reverse { combine(second, first)? } else { combine(first, second)? };
        mat_stack.push(combined);
        Ok(next_depth)
      },
      | TraversalStep::PushAttributes(attrs) => {
        let current = attr_stack.last().unwrap_or(&self.default_attributes);
        attr_stack.push(current.and(attrs));
        Ok(depth)
      },
      | TraversalStep::PopAttributes => {
        if attr_stack.len() <= 1 {
          return Err(StreamError::from_message("attribute stack underflow on PopAttributes"));
        }
        let popped = attr_stack.pop();
        drop(popped);
        Ok(depth)
      },
      | TraversalStep::EnterIsland(island_id) => {
        island_tracking.enter_island(*island_id);
        Ok(depth)
      },
      | TraversalStep::ExitIsland => {
        let _exited = island_tracking.exit_island()?;
        Ok(depth)
      },
    }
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
