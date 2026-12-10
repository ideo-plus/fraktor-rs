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

//! Unified stream failure value (`StreamError`, #1884).

use alloc::{boxed::Box, string::String};
use core::{any::Any, fmt};

use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;

use super::MessageStreamError;
use crate::kernel::sync::Arc;

/// Cloneable, island-crossing stream failure wrapping `core::error::Error + Send + Sync + 'static`.
///
/// Mirrors Pekko's shared `Throwable` failure channel: clones share identity
/// ([`same_instance`](Self::same_instance)) across fan-out branches and island boundaries.
#[derive(Clone)]
pub struct StreamError {
  inner: Arc<dyn core::error::Error + Send + Sync + 'static>,
}

impl StreamError {
  /// Wraps any `core::error::Error + Send + Sync + 'static` into a `StreamError`.
  #[must_use]
  pub fn from_error<E: core::error::Error + Send + Sync + 'static>(error: E) -> Self {
    let boxed: Box<dyn core::error::Error + Send + Sync + 'static> = Box::new(error);
    Self { inner: Arc::from(boxed) }
  }

  /// Creates a message-backed `StreamError`.
  #[must_use]
  pub fn from_message(message: impl Into<String>) -> Self {
    Self::from_error(MessageStreamError::new(message))
  }

  /// Converts a caught panic payload (`ExecutionHost::catch`) into a `StreamError`.
  #[must_use]
  pub fn from_panic_payload(payload: Box<dyn Any + Send>) -> Self {
    if let Some(text) = payload.downcast_ref::<&'static str>() {
      Self::from_message(*text)
    } else if let Some(text) = payload.downcast_ref::<String>() {
      Self::from_message(text.clone())
    } else {
      Self::from_message("stream stage panicked")
    }
  }

  /// Converts an actor [`FailureCause`] into a `StreamError`.
  #[must_use]
  pub fn from_failure_cause(cause: &FailureCause) -> Self {
    if let Some(msg) = cause.message() {
      Self::from_message(msg)
    } else {
      Self::from_message("actor failure")
    }
  }

  /// Returns `true` if `self` and `other` share the exact same underlying error instance.
  #[must_use]
  pub fn same_instance(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.inner, &other.inner)
  }

  /// Downcasts the underlying error to concrete type `E`.
  #[must_use]
  pub fn downcast_ref<E: core::error::Error + 'static>(&self) -> Option<&E> {
    self.inner.downcast_ref::<E>()
  }
}

impl fmt::Debug for StreamError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_tuple("StreamError").field(&self.inner).finish()
  }
}

impl fmt::Display for StreamError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&*self.inner, f)
  }
}

impl core::error::Error for StreamError {
  fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
    self.inner.source()
  }
}
