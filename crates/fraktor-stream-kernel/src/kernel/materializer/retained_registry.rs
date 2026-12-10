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

//! Active-boundary retention registry owned by `StreamMaterializer`.

use alloc::{boxed::Box, collections::BTreeMap, vec::Vec};
use core::any::Any;

use crate::kernel::sync::{Arc, LockCell};

type CleanupFn = Box<dyn FnOnce() + Send>;

struct RetainedEntry {
  resource: Arc<dyn Any + Send + Sync>,
  on_shutdown: Option<CleanupFn>,
  on_release: Option<CleanupFn>,
}

struct RegistryState {
  next_id: u64,
  entries: BTreeMap<u64, RetainedEntry>,
}

/// Owns strong references to active materialized stream boundaries until termination, cancel,
/// or materializer shutdown.
///
/// Released entries and shutdown hooks always execute strictly outside the [`LockCell`].
pub(crate) struct RetainedRegistry {
  state: LockCell<RegistryState>,
}

impl RetainedRegistry {
  /// Creates an empty retention registry.
  #[must_use]
  pub(crate) fn new() -> Self {
    Self { state: LockCell::new(RegistryState { next_id: 1, entries: BTreeMap::new() }) }
  }

  /// Retains `resource` without custom shutdown or release hooks.
  pub(crate) fn retain(&self, resource: Arc<dyn Any + Send + Sync>) -> u64 {
    self.retain_with_hooks(resource, None, None)
  }

  /// Retains `resource` with optional `on_shutdown` abort hook and `on_release` cleanup hook.
  pub(crate) fn retain_with_hooks(
    &self,
    resource: Arc<dyn Any + Send + Sync>,
    on_shutdown: Option<CleanupFn>,
    on_release: Option<CleanupFn>,
  ) -> u64 {
    let mut pending = Some(RetainedEntry { resource, on_shutdown, on_release });
    let (id, prev) = self.state.with(|st| {
      let id = st.next_id;
      st.next_id = st.next_id.wrapping_add(1);
      let prev = pending.take().and_then(|res| st.entries.insert(id, res));
      (id, prev)
    });
    drop(pending);
    drop(prev);
    id
  }

  /// Removes `id` from the registry, invokes `on_release`, and drops the resource outside the lock.
  pub(crate) fn release(&self, id: u64) {
    let removed = self.state.with(|st| st.entries.remove(&id));
    if let Some(mut entry) = removed {
      if let Some(on_release) = entry.on_release.take() {
        on_release();
      }
      drop(entry);
    }
  }

  /// Aborts and clears all retained boundaries on materializer shutdown strictly outside the lock.
  pub(crate) fn shutdown_all(&self) {
    let entries = self.state.with(|st| core::mem::take(&mut st.entries));
    let mut hooks: Vec<CleanupFn> = Vec::new();
    let mut releases: Vec<CleanupFn> = Vec::new();
    let mut resources: Vec<Arc<dyn Any + Send + Sync>> = Vec::new();
    for (_id, mut entry) in entries {
      if let Some(h) = entry.on_shutdown.take() {
        hooks.push(h);
      }
      if let Some(r) = entry.on_release.take() {
        releases.push(r);
      }
      resources.push(entry.resource);
    }
    for hook in hooks {
      hook();
    }
    for rel in releases {
      rel();
    }
    drop(resources);
  }

  /// Returns the number of currently retained active boundaries.
  #[must_use]
  pub(crate) fn len(&self) -> usize {
    self.state.with(|st| st.entries.len())
  }
}

impl Drop for RetainedRegistry {
  fn drop(&mut self) {
    let entries = self.state.with(|st| core::mem::take(&mut st.entries));
    drop(entries);
  }
}
