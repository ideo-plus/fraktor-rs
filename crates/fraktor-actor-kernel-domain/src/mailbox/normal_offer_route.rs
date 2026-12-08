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

//! Pure routing table for normal messages offered to a mailbox.

use crate::mailbox::MailboxStatusWord;

#[cfg(test)]
#[path = "normal_offer_route_test.rs"]
mod tests;

/// The outcome of offering a normal user envelope to a mailbox.
///
/// Mirrors `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt` and
/// Pekko's `BoundedQueueBasedMessageQueue.enqueue` /
/// `Mailboxes.onDeadLetterMailboxEnqueue`: every rejected envelope—whether
/// refused because the mailbox is closed or because a bounded queue is full—is
/// published to dead letters inline on the sender's thread (`on_sender = true`).
#[derive(Clone, Copy)]
pub enum NormalOfferRoute {
  /// The mailbox is open and its queue has room; the envelope is queued.
  Accept,
  /// The mailbox is open but the bounded queue is full; publish to dead
  /// letters inline on the sender thread.
  DeadLetterOverflow {
    /// Whether publication runs synchronously on the sender's thread.
    on_sender: bool,
  },
  /// The mailbox is closed; publish to dead letters inline on the sender
  /// thread.
  DeadLetterClosed {
    /// Whether publication runs synchronously on the sender's thread.
    on_sender: bool,
  },
}

impl NormalOfferRoute {
  /// Decides the route for a normal envelope given the mailbox status word and
  /// whether the queue has room.
  pub const fn decide(status: MailboxStatusWord, has_room: bool) -> Self {
    if status.is_closed() {
      Self::DeadLetterClosed { on_sender: true }
    } else if has_room {
      Self::Accept
    } else {
      Self::DeadLetterOverflow { on_sender: true }
    }
  }

  /// Decides the route for a normal envelope against a bounded queue holding
  /// `queued` messages out of `capacity`.
  pub const fn decide_bounded(status: MailboxStatusWord, queued: u32, capacity: u32) -> Self {
    Self::decide(status, queued < capacity)
  }
}
