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

//! The typed, `no_std`-compatible failure value returned by actor hooks.

use alloc::{boxed::Box, string::String};
use core::{any::Any, error::Error, fmt};

use crate::kernel::{actor::supervision::ErrorCause, sync::Arc};

#[cfg(test)]
#[path = "actor_error_test.rs"]
mod tests;

/// Static dispatch table for one concrete error type stored in [`ActorError`].
struct ErrorVTable {
  cause_type: fn() -> &'static str,
  display: fn(&(dyn Any + Send + Sync), &mut fmt::Formatter<'_>) -> fmt::Result,
  debug: fn(&(dyn Any + Send + Sync), &mut fmt::Formatter<'_>) -> fmt::Result,
  as_error: fn(&(dyn Any + Send + Sync)) -> Option<&(dyn Error + Send + Sync + 'static)>,
}

/// Internal `core::error::Error` wrapper for ad-hoc text errors created via
/// [`ActorError::message`].
#[derive(Debug)]
struct MessageError(String);

impl fmt::Display for MessageError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.0)
  }
}

impl Error for MessageError {}

/// Thin `core::error::Error` adapter returned by [`ActorError::into_boxed_error`].
struct BoxedActorError(ActorError);

impl fmt::Display for BoxedActorError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.0, formatter)
  }
}

impl fmt::Debug for BoxedActorError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(&self.0, formatter)
  }
}

impl Error for BoxedActorError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    self.0.as_error().and_then(Error::source)
  }
}

/// The failure value returned by a classic or typed actor hook (`Result<_, ActorError>`).
///
/// Mirrors the `Throwable` that a Pekko actor throws to trigger supervision
/// (`ActorCell.scala:569-585`), without requiring `std::panic::catch_unwind`:
///
/// - `ActorError` intentionally does **not** implement `core::error::Error` so that the blanket
///   `impl<E: core::error::Error + Send + Sync + 'static> From<E> for ActorError` compiles without
///   colliding with `core`'s reflexive `From<T> for T` (`E0119`). Any `core::error::Error + Send +
///   Sync + 'static` value converts directly with `?`.
/// - The concrete value is kept in a single `Arc<dyn Any + Send + Sync>` (using
///   `crate::kernel::sync::Arc` for `no_std` and `thumbv6m`/`thumbv7em` portability), so converting
///   into [`ErrorCause::Shared`] is zero-copy, lock-free, and preserves exact `TypeId`,
///   `type_name::<E>()`, `Arc::ptr_eq` identity, and `core::error::Error::source` traversal.
/// - Callers that need a `core::error::Error` trait object at an external boundary can use
///   [`as_error`](Self::as_error) or [`into_boxed_error`](Self::into_boxed_error).
#[derive(Clone)]
pub struct ActorError {
  value: Arc<dyn Any + Send + Sync>,
  vtable: &'static ErrorVTable,
}

impl ActorError {
  /// Creates an [`ActorError`] carrying a human-readable message.
  pub fn message(message: impl Into<String>) -> Self {
    Self::from(MessageError(message.into()))
  }

  /// Creates an [`ActorError`] carrying an arbitrary concrete value `T` that
  /// does not necessarily implement `core::error::Error`.
  ///
  /// The value `T` is stored directly without an extra wrapper so
  /// [`is::<T>`](Self::is), [`downcast_ref::<T>`](Self::downcast_ref), and
  /// `FailureCause::is::<T>` / `with_ref::<T>` match `T` directly.
  pub fn custom<T: Any + Send + Sync + fmt::Display + fmt::Debug + 'static>(value: T) -> Self {
    const fn vtable_for<T: Any + Send + Sync + fmt::Display + fmt::Debug + 'static>() -> &'static ErrorVTable {
      &ErrorVTable {
        cause_type: core::any::type_name::<T>,
        display: |any, formatter| match any.downcast_ref::<T>() {
          | Some(concrete) => fmt::Display::fmt(concrete, formatter),
          | None => formatter.write_str(core::any::type_name::<T>()),
        },
        debug: |any, formatter| match any.downcast_ref::<T>() {
          | Some(concrete) => fmt::Debug::fmt(concrete, formatter),
          | None => formatter.write_str(core::any::type_name::<T>()),
        },
        as_error: |_| None,
      }
    }

    let boxed: Box<dyn Any + Send + Sync> = Box::new(value);
    Self { value: Arc::from(boxed), vtable: vtable_for::<T>() }
  }

  /// Returns whether the stored failure value has the concrete type `T`.
  pub fn is<T: Any>(&self) -> bool {
    self.value.as_ref().is::<T>()
  }

  /// Borrows the stored failure value as `&T` when its concrete type is `T`.
  pub fn downcast_ref<T: Any>(&self) -> Option<&T> {
    self.value.as_ref().downcast_ref::<T>()
  }

  /// Returns the Rust type name of the concrete failure value
  /// (`core::any::type_name::<E>()`), mirroring Pekko's `Throwable.getClass`.
  pub fn cause_type(&self) -> &'static str {
    (self.vtable.cause_type)()
  }

  /// Borrows the stored failure as a `core::error::Error` trait object when it
  /// was created from an `Error` implementation (via `From<E>` or
  /// [`message`](Self::message)), enabling `source()` chain inspection.
  ///
  /// Returns `None` for non-`Error` values created with [`custom`](Self::custom).
  pub fn as_error(&self) -> Option<&(dyn Error + Send + Sync + 'static)> {
    (self.vtable.as_error)(self.value.as_ref())
  }

  /// Converts this failure into a boxed `core::error::Error + Send + Sync`
  /// for boundaries that require an `Error` trait object.
  pub fn into_boxed_error(self) -> Box<dyn Error + Send + Sync> {
    Box::new(BoxedActorError(self))
  }

  /// Returns whether `self` and `other` share the exact same underlying error
  /// instance (`Arc::ptr_eq`), mirroring Pekko's `Throwable` reference identity.
  pub fn same_instance(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.value, &other.value)
  }

  /// Moves the underlying shared `Arc` directly into [`ErrorCause::Shared`]
  /// without allocating or locking.
  #[cfg_attr(not(test), expect(dead_code, reason = "wired into classic Actor hooks in #2194 (PR 2)"))]
  pub(crate) fn into_error_cause(self) -> ErrorCause {
    ErrorCause::Shared(self.value)
  }

  /// Clones the underlying shared `Arc` into [`ErrorCause::Shared`] without
  /// allocating or locking.
  #[cfg_attr(not(test), expect(dead_code, reason = "wired into classic Actor hooks in #2194 (PR 2)"))]
  pub(crate) fn to_error_cause(&self) -> ErrorCause {
    ErrorCause::Shared(Arc::clone(&self.value))
  }
}

impl<E: Error + Send + Sync + 'static> From<E> for ActorError {
  fn from(error: E) -> Self {
    const fn vtable_for<E: Error + Send + Sync + 'static>() -> &'static ErrorVTable {
      &ErrorVTable {
        cause_type: core::any::type_name::<E>,
        display: |any, formatter| match any.downcast_ref::<E>() {
          | Some(concrete) => fmt::Display::fmt(concrete, formatter),
          | None => formatter.write_str(core::any::type_name::<E>()),
        },
        debug: |any, formatter| match any.downcast_ref::<E>() {
          | Some(concrete) => fmt::Debug::fmt(concrete, formatter),
          | None => formatter.write_str(core::any::type_name::<E>()),
        },
        as_error: |any| any.downcast_ref::<E>().map(|concrete| concrete as &(dyn Error + Send + Sync + 'static)),
      }
    }

    let boxed: Box<dyn Any + Send + Sync> = Box::new(error);
    Self { value: Arc::from(boxed), vtable: vtable_for::<E>() }
  }
}

impl fmt::Display for ActorError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    (self.vtable.display)(self.value.as_ref(), formatter)
  }
}

impl fmt::Debug for ActorError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    (self.vtable.debug)(self.value.as_ref(), formatter)
  }
}
