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

//! An unhandled message event carrying a typed or classic message.

use core::fmt;

use fraktor_actor_kernel::kernel::{
  actor::UnhandledMessage as ClassicUnhandledMessage, actor_ref::ActorRef as ClassicActorRef,
};

use crate::adapter::{CarriedMessage, LentMessage};

/// An unhandled message observed on the system event stream, with typed payload
/// inspection.
///
/// Mirrors `org.apache.pekko.actor.UnhandledMessage` as received by typed test
/// probes (`ActorTestKit.createUnhandledMessageProbe`).
#[derive(Clone)]
pub struct UnhandledMessage {
  classic: ClassicUnhandledMessage,
}

impl UnhandledMessage {
  /// Wraps a kernel [`ClassicUnhandledMessage`].
  #[must_use]
  pub fn from_classic(classic: ClassicUnhandledMessage) -> Self {
    Self { classic }
  }

  /// Returns the underlying kernel unhandled message event.
  #[must_use]
  pub fn classic(&self) -> &ClassicUnhandledMessage {
    &self.classic
  }

  /// Returns the sender recorded on the event.
  #[must_use]
  pub fn sender(&self) -> &ClassicActorRef {
    self.classic.sender()
  }

  /// Returns the recipient that left the message unhandled.
  #[must_use]
  pub fn recipient(&self) -> &ClassicActorRef {
    self.classic.recipient()
  }

  /// Borrows the payload as `&T` — whether stored directly as `T` or wrapped in
  /// a typed actor's envelope — and invokes `f` with no lock held.
  ///
  /// When a regular typed actor returns `Behaviors::unhandled()`,
  /// `ActorAdapter` has already moved the message into the behavior by value
  /// and publishes an empty `CarriedMessage`, so this returns `None` even when
  /// `T` matches. Unhandled messages published from `StashBuffer` still carry
  /// the value and return `Some`.
  pub fn with_message<T: 'static, R>(&self, f: impl FnOnce(&T) -> R) -> Option<R> {
    let raw = self.classic.message();
    if let Some(direct) = raw.downcast_ref::<T>() {
      return Some(f(direct));
    }
    let carried = raw.downcast_ref::<CarriedMessage<T>>()?;
    let lent = LentMessage::lend(carried);
    lent.message().map(f)
  }
}

impl fmt::Debug for UnhandledMessage {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("UnhandledMessage")
      .field("sender", self.classic.sender())
      .field("recipient", self.classic.recipient())
      .finish()
  }
}
