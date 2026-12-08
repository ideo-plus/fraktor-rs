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

//! The pure bit-level status word of a mailbox.

#[cfg(test)]
#[path = "mailbox_status_word_test.rs"]
mod tests;

/// Pure representation of a mailbox's 32-bit status word.
///
/// Mirrors the bit layout of `org.apache.pekko.dispatch.Mailbox`:
/// bit 0 is closed, bit 1 is scheduled, bit 2 is the "has system messages"
/// flag, and the suspend count lives from bit 3 upward (`SUSPEND_UNIT = 8`).
/// Once closed is set, it never clears.
#[derive(Clone, Copy)]
pub struct MailboxStatusWord(u32);

impl MailboxStatusWord {
  /// Bit 0: the mailbox is closed and never reopens.
  pub const CLOSED: u32 = 1;
  /// Bit 2: a system message has been enqueued.
  pub const HAS_SYSTEM_MESSAGES: u32 = 4;
  /// Bit 1: a dispatcher run is currently scheduled for this mailbox.
  pub const SCHEDULED: u32 = 2;
  /// Bits that prevent processing a normal message: closed or suspended.
  pub const SHOULD_NOT_PROCESS: u32 = !(Self::SCHEDULED | Self::HAS_SYSTEM_MESSAGES);
  /// Bit 3 upward: one unit of suspend count.
  pub const SUSPEND_UNIT: u32 = 8;

  /// Creates an open, idle, unsuspended status word (`0`).
  pub const fn new() -> Self {
    Self(0)
  }

  /// Wraps a raw 32-bit status word.
  pub const fn from_raw(raw: u32) -> Self {
    Self(raw)
  }

  /// Returns the underlying 32-bit status word.
  pub const fn raw(self) -> u32 {
    self.0
  }

  /// Returns whether the closed bit is set.
  pub const fn is_closed(self) -> bool {
    (self.0 & Self::CLOSED) != 0
  }

  /// Returns whether the scheduled bit is set.
  pub const fn is_scheduled(self) -> bool {
    (self.0 & Self::SCHEDULED) != 0
  }

  /// Returns whether the "has system messages" flag is set.
  pub const fn has_system_messages(self) -> bool {
    (self.0 & Self::HAS_SYSTEM_MESSAGES) != 0
  }

  /// Returns whether the suspend count is greater than zero.
  pub const fn is_suspended(self) -> bool {
    self.0 >= Self::SUSPEND_UNIT
  }

  /// Returns the current suspend count.
  pub const fn suspend_count(self) -> u32 {
    self.0 / Self::SUSPEND_UNIT
  }

  /// Returns whether a run may process a normal message: open and not
  /// suspended.
  pub const fn should_process_message(self) -> bool {
    (self.0 & Self::SHOULD_NOT_PROCESS) == 0
  }

  /// Returns whether a run would have work, given queue occupancy.
  ///
  /// A closed mailbox can never be scheduled, a suspended mailbox only runs
  /// for system messages, and an open unsuspended mailbox runs for either.
  pub const fn can_be_scheduled(self, has_messages: bool, has_system_messages: bool) -> bool {
    if self.is_closed() {
      false
    } else if self.is_suspended() {
      has_system_messages
    } else {
      has_messages || has_system_messages
    }
  }

  /// Sets the scheduled bit and returns `(next, won)` where `won` is `true`
  /// only when the mailbox was open and not yet scheduled.
  pub const fn set_as_scheduled(self) -> (Self, bool) {
    let next = Self(self.0 | Self::SCHEDULED);
    let won = (self.0 & (Self::CLOSED | Self::SCHEDULED)) == 0;
    (next, won)
  }

  /// Clears the scheduled bit.
  pub const fn set_as_idle(self) -> Self {
    Self(self.0 & !Self::SCHEDULED)
  }

  /// Raises the "has system messages" flag.
  pub const fn raise_system_flag(self) -> Self {
    Self(self.0 | Self::HAS_SYSTEM_MESSAGES)
  }

  /// Clears the "has system messages" flag.
  pub const fn clear_system_flag(self) -> Self {
    Self(self.0 & !Self::HAS_SYSTEM_MESSAGES)
  }

  /// Increments the suspend count by one when open.
  ///
  /// Returns `None` if incrementing would overflow `u32`, `Some((self, false))`
  /// when closed, or `Some((next, transitioned_to_suspended))` when open.
  pub const fn try_suspend(self) -> Option<(Self, bool)> {
    if self.is_closed() {
      return Some((self, false));
    }
    match self.0.checked_add(Self::SUSPEND_UNIT) {
      | Some(next) => Some((Self(next), self.0 < Self::SUSPEND_UNIT)),
      | None => None,
    }
  }

  /// Decrements the suspend count by one when open, saturating at zero.
  ///
  /// Returns `(self, false)` when closed, or `(next, !next.is_suspended())`
  /// when open.
  pub const fn resume(self) -> (Self, bool) {
    if self.is_closed() {
      return (self, false);
    }
    let next = if self.0 < Self::SUSPEND_UNIT { self.0 } else { self.0 - Self::SUSPEND_UNIT };
    (Self(next), next < Self::SUSPEND_UNIT)
  }

  /// Sets the closed bit and returns `(next, transitioned)` where
  /// `transitioned` is `true` only when the mailbox was open before.
  pub const fn become_closed(self) -> (Self, bool) {
    let next = Self(self.0 | Self::CLOSED);
    let transitioned = (self.0 & Self::CLOSED) == 0;
    (next, transitioned)
  }
}

impl Default for MailboxStatusWord {
  fn default() -> Self {
    Self::new()
  }
}
