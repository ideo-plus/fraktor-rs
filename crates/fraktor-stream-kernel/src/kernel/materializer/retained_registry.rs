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

use alloc::collections::BTreeMap;
use core::any::Any;

use crate::kernel::sync::{Arc, LockCell};

struct RegistryState {
  next_id: u64,
  entries: BTreeMap<u64, Arc<dyn Any + Send + Sync>>,
}

/// Owns strong references to active materialized stream boundaries until termination or cancel.
///
/// Released entries are always dropped strictly outside the [`LockCell`] critical section.
pub(crate) struct RetainedRegistry {
  state: LockCell<RegistryState>,
}

impl RetainedRegistry {
  /// Creates an empty retention registry.
  #[must_use]
  pub(crate) fn new() -> Self {
    Self { state: LockCell::new(RegistryState { next_id: 1, entries: BTreeMap::new() }) }
  }

  /// Retains `resource` and returns its unique release token.
  pub(crate) fn retain(&self, resource: Arc<dyn Any + Send + Sync>) -> u64 {
    let mut pending = Some(resource);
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

  /// Removes `id` from the registry and drops the retained resource outside the lock.
  pub(crate) fn release(&self, id: u64) {
    let removed = self.state.with(|st| st.entries.remove(&id));
    drop(removed);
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
