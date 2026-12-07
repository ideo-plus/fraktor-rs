// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The cause of a failure.

use alloc::sync::Arc;
use core::{any::Any, fmt};

/// The value a failure was raised with.
///
/// Stands for the `Throwable` that Pekko's `ChildFailed` carries. Two causes
/// are equal when they are the same value, as two exceptions are in Pekko.
#[derive(Clone)]
pub struct FailureCause {
  value: Arc<dyn Any + Send + Sync>,
  type_name: &'static str,
}

impl FailureCause {
  /// Creates a cause that holds `cause`.
  pub fn new<E: Any + Send + Sync>(cause: E) -> Self {
    Self { value: Arc::new(cause), type_name: core::any::type_name::<E>() }
  }

  /// Borrows the value as `&E` when it has the type `E`.
  #[must_use]
  pub fn downcast_ref<E: Any>(&self) -> Option<&E> {
    self.value.downcast_ref::<E>()
  }
}

impl PartialEq for FailureCause {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.value, &other.value)
  }
}

impl Eq for FailureCause {}

impl fmt::Debug for FailureCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_tuple("FailureCause").field(&self.type_name).finish()
  }
}
