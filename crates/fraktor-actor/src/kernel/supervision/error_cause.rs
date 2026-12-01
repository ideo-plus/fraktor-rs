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

//! The concrete value a failure threw, kept for the event it becomes.

use alloc::boxed::Box;
use alloc::string::String;
use core::any::{Any, TypeId};
use core::fmt;

use crate::kernel::sync::{lock, Arc};

/// The value a failure threw.
///
/// Pekko keeps the `Throwable` a failing actor raised on the `Error` event it
/// publishes, so a subscriber reads the value itself and the runtime class of
/// the cause. The port keeps the panic payload here instead. A `&'static str`
/// and a `String` are `Sync` and are shared as they are, the same way the
/// logger shares a cause; any other payload only promises `Send`, so it is
/// kept behind a lock to keep the event `Send + Sync` without losing the value
/// or its exact [`TypeId`].
#[derive(Clone)]
pub(crate) enum ErrorCause {
  /// A payload that is `Send + Sync`, shared the way the logger shares a cause.
  Shared(Arc<dyn Any + Send + Sync>),
  /// A payload that is only known to be `Send`, behind a lock.
  Captured(Arc<spin::Mutex<Box<dyn Any + Send>>>),
}

impl ErrorCause {
  /// Keeps `payload`, sharing it when its concrete type is one the logger can
  /// share and locking it otherwise.
  pub(crate) fn from_payload(payload: Box<dyn Any + Send>) -> Self {
    if let Some(text) = payload.downcast_ref::<&'static str>().copied() {
      return Self::Shared(Arc::new(text));
    }
    if let Some(text) = payload.downcast_ref::<String>() {
      let text: String = text.clone();
      return Self::Shared(Arc::new(text));
    }
    Self::Captured(Arc::new(spin::Mutex::new(payload)))
  }

  /// Returns the `TypeId` of the value, whatever kind of payload it is.
  pub(crate) fn type_id(&self) -> TypeId {
    match self {
      | Self::Shared(cause) => {
        let value: &(dyn Any + Send + Sync) = cause.as_ref();
        value.type_id()
      },
      | Self::Captured(cause) => {
        let guard = lock(cause);
        let value: &(dyn Any + Send) = &**guard;
        value.type_id()
      },
    }
  }

  /// Returns whether the value has the concrete type `T`.
  pub(crate) fn is<T: 'static>(&self) -> bool {
    self.with_ref::<T, _>(|_| ()).is_some()
  }

  /// Borrows the value as `&T` when it has the concrete type `T`.
  ///
  /// A captured payload is locked for the call. `f` must not call back into
  /// an accessor of the same failure event: the lock is not reentrant.
  pub(crate) fn with_ref<T: 'static, R>(&self, f: impl FnOnce(&T) -> R) -> Option<R> {
    match self {
      | Self::Shared(cause) => cause.as_ref().downcast_ref::<T>().map(f),
      | Self::Captured(cause) => {
        let guard = lock(cause);
        let value: &(dyn Any + Send) = &**guard;
        value.downcast_ref::<T>().map(f)
      },
    }
  }

  /// Returns the value as the shared pointer the logger takes, when it can be
  /// shared.
  pub(crate) fn shared(&self) -> Option<Arc<dyn Any + Send + Sync>> {
    match self {
      | Self::Shared(cause) => Some(Arc::clone(cause)),
      | Self::Captured(_) => None,
    }
  }
}

impl fmt::Debug for ErrorCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("ErrorCause(..)")
  }
}
