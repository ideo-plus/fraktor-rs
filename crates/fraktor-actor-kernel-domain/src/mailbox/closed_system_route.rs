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

//! Pure routing table for system messages arriving at a closed mailbox.

use crate::mailbox::ClosedSystemMessageKind;

#[cfg(test)]
#[path = "closed_system_route_test.rs"]
mod tests;

/// The destination chosen for a system message refused by a closed mailbox.
///
/// Mirrors `crates/fraktor-actor/specs/closed_mailbox_routing.qnt` and Pekko's
/// dead letter mailbox rules (`Mailbox.scala:500-505`, `Mailboxes.scala:61-63`,
/// `ActorRef.scala:688-696`, `ActorRef.scala:711-722`).
#[derive(Clone, Copy)]
pub enum ClosedSystemRoute {
  /// Reply immediately to the watcher with `DeathWatchNotification(watchee,
  /// existence_confirmed, address_terminated)`.
  ReplyDeathWatchNotification {
    /// Whether the watchee existed when the watch arrived (`false` for a
    /// closed mailbox).
    existence_confirmed: bool,
    /// Whether the remote address terminated (`false` for local actors).
    address_terminated: bool,
  },
  /// Drop the message without publishing a dead letter (`Unwatch`, or `Watch`
  /// when `watchee` or `watcher` is `deadLetters`).
  Drop,
  /// Convert the `DeathWatchNotification` into a `Terminated` notice and route
  /// it through the undeliverable rules (suppressed dead letter).
  PublishTerminatedAsSuppressed,
  /// Publish as `SuppressedDeadLetter(msg, sender = recipient, recipient =
  /// deadLetters)`.
  PublishSuppressedDeadLetter,
  /// Publish as `DeadLetter(msg, sender = recipient, recipient = recipient)`.
  PublishDeadLetter,
}

impl ClosedSystemRoute {
  /// Decides where a system message of `kind` goes when its target mailbox is
  /// closed.
  ///
  /// `involves_dead_letters` is `true` for a `Watch` when either `watchee` or
  /// `watcher` is the system's `deadLetters` reference.
  pub const fn decide(kind: ClosedSystemMessageKind, involves_dead_letters: bool) -> Self {
    match kind {
      | ClosedSystemMessageKind::Watch => {
        if involves_dead_letters {
          Self::Drop
        } else {
          Self::ReplyDeathWatchNotification { existence_confirmed: false, address_terminated: false }
        }
      },
      | ClosedSystemMessageKind::Unwatch => Self::Drop,
      | ClosedSystemMessageKind::DeathWatchNotification => Self::PublishTerminatedAsSuppressed,
      | ClosedSystemMessageKind::Terminate => Self::PublishSuppressedDeadLetter,
      | ClosedSystemMessageKind::Other => Self::PublishDeadLetter,
    }
  }
}
