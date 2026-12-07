// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The effect of registering a message adapter.

use std::{any::TypeId, fmt, sync::Arc};

use fraktor_actor_typed::context::ErasedMessageAdapter;

/// A message adapter registered through `ActorContext::message_adapter`.
///
/// Mirrors `Effect.MessageAdapter`.
pub struct MessageAdapter<T: 'static> {
  message_type: TypeId,
  message_type_name: &'static str,
  adapt: ErasedMessageAdapter<T>,
}

impl<T: 'static> MessageAdapter<T> {
  /// Creates a recorded `MessageAdapter` effect.
  pub(crate) fn new(message_type: TypeId, message_type_name: &'static str, adapt: ErasedMessageAdapter<T>) -> Self {
    Self { message_type, message_type_name, adapt }
  }

  /// Transforms the adapted output message type from `T` to `U`.
  pub(crate) fn map_target<U: 'static>(self, map: impl Fn(T) -> U + Send + Sync + 'static) -> MessageAdapter<U> {
    let prev = self.adapt;
    let adapt: ErasedMessageAdapter<U> = Arc::new(move |msg| map(prev(msg)));
    MessageAdapter { message_type: self.message_type, message_type_name: self.message_type_name, adapt }
  }

  /// Returns the `TypeId` of the adapted input message type.
  #[must_use]
  pub fn message_type_id(&self) -> TypeId {
    self.message_type
  }

  /// Returns the Rust type name of the adapted input message type.
  #[must_use]
  pub fn message_type_name(&self) -> &'static str {
    self.message_type_name
  }

  /// Returns whether this adapter accepts messages of type `U`.
  #[must_use]
  pub fn is_for<U: 'static>(&self) -> bool {
    self.message_type == TypeId::of::<U>()
  }

  /// Applies the adapter function to `message`.
  ///
  /// # Panics
  ///
  /// Panics if `U` does not match the input type this adapter was registered
  /// for.
  pub fn adapt<U: Send + 'static>(&self, message: U) -> T {
    assert!(
      self.is_for::<U>(),
      "message adapter expects {}, got {}",
      self.message_type_name,
      std::any::type_name::<U>()
    );
    (self.adapt)(Box::new(message))
  }
}

impl<T: 'static> Clone for MessageAdapter<T> {
  fn clone(&self) -> Self {
    Self { message_type: self.message_type, message_type_name: self.message_type_name, adapt: Arc::clone(&self.adapt) }
  }
}

impl<T: 'static> PartialEq for MessageAdapter<T> {
  fn eq(&self, other: &Self) -> bool {
    self.message_type == other.message_type && Arc::ptr_eq(&self.adapt, &other.adapt)
  }
}

impl<T: 'static> Eq for MessageAdapter<T> {}

impl<T: 'static> fmt::Debug for MessageAdapter<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("MessageAdapter").field("message_type_name", &self.message_type_name).finish()
  }
}
