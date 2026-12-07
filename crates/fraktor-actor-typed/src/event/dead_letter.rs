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

//! A dead letter event carrying a typed or classic message.

use core::fmt;

use fraktor_actor_kernel::kernel::{actor::DeadLetter as ClassicDeadLetter, actor_ref::ActorRef as ClassicActorRef};

use crate::adapter::{CarriedMessage, LentMessage};

/// A dead letter observed on the system event stream, with typed payload
/// inspection.
///
/// Mirrors `org.apache.pekko.actor.DeadLetter` as received by typed test probes
/// (`ActorTestKit.createDeadLetterProbe`). Typed actors send undeliverable
/// messages wrapped in an internal `CarriedMessage` envelope;
/// [`with_message`](Self::with_message) unwraps that envelope with no lock
/// held.
#[derive(Clone)]
pub struct DeadLetter {
  classic: ClassicDeadLetter,
}

impl DeadLetter {
  /// Wraps a kernel [`ClassicDeadLetter`].
  #[must_use]
  pub fn from_classic(classic: ClassicDeadLetter) -> Self {
    Self { classic }
  }

  /// Returns the underlying kernel dead letter.
  #[must_use]
  pub fn classic(&self) -> &ClassicDeadLetter {
    &self.classic
  }

  /// Returns the sender recorded on the dead letter.
  #[must_use]
  pub fn sender(&self) -> &ClassicActorRef {
    self.classic.sender()
  }

  /// Returns the recipient recorded on the dead letter.
  #[must_use]
  pub fn recipient(&self) -> &ClassicActorRef {
    self.classic.recipient()
  }

  /// Borrows the payload as `&T` — whether stored directly as `T` or wrapped in
  /// a typed actor's envelope — and invokes `f` with no lock held.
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

impl fmt::Debug for DeadLetter {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("DeadLetter")
      .field("sender", self.classic.sender())
      .field("recipient", self.classic.recipient())
      .finish()
  }
}
