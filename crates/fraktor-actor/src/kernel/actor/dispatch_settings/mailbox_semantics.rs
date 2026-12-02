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

//! The message-queue semantics a mailbox produces.

use alloc::borrow::Cow;

/// The message-queue semantics produced by a mailbox type.
///
/// Mirrors Pekko's `ProducesMessageQueue[T]` marker hierarchy across the
/// built-in mailboxes of `reference.conf` plus custom semantics identified by
/// name.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum MailboxSemantics {
  /// Unbounded FIFO mailbox (`UnboundedMessageQueueSemantics`).
  #[default]
  Unbounded,
  /// Bounded FIFO mailbox (`BoundedMessageQueueSemantics`).
  Bounded,
  /// Unbounded deque mailbox (`UnboundedDequeBasedMessageQueueSemantics`).
  UnboundedDeque,
  /// Bounded deque mailbox (`BoundedDequeBasedMessageQueueSemantics`).
  BoundedDeque,
  /// Unbounded control-aware mailbox
  /// (`UnboundedControlAwareMessageQueueSemantics`).
  UnboundedControlAware,
  /// Bounded control-aware mailbox
  /// (`BoundedControlAwareMessageQueueSemantics`).
  BoundedControlAware,
  /// Logger mailbox (`LoggerMessageQueueSemantics`).
  Logger,
  /// Custom queue semantics identified by its configuration key.
  Custom(Cow<'static, str>),
}
