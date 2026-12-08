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

//! The status word of a mailbox.

use fraktor_actor_kernel_domain::mailbox::MailboxStatusWord;
use portable_atomic::{AtomicU32, Ordering};

#[cfg(test)]
#[path = "mailbox_status_test.rs"]
mod tests;

/// The status of a mailbox in one atomic word.
///
/// Mirrors the `status` of `org.apache.pekko.dispatch.Mailbox`
/// (`Mailbox.scala:47-55`, `:160-230`): bit 0 is closed and bit 1 is scheduled.
/// Bit 2 is the "has system messages" flag, which Pekko does not have, and the
/// suspend count lives from bit 3 up.
/// Closed never clears; once it is set, the other bits mean nothing.
///
/// The operations are the status part of `specs/mailbox_scheduling.qnt`.
/// Scheduling takes two steps there and here: the caller reads
/// [`can_be_scheduled`](Self::can_be_scheduled), then calls
/// [`set_as_scheduled`](Self::set_as_scheduled), one `fetch_or` that looks at
/// the closed and scheduled bits only, as Pekko's `setAsScheduled` looks only
/// at `shouldScheduleMask`.
pub(crate) struct MailboxStatus(AtomicU32);

impl MailboxStatus {
  pub(crate) const fn new() -> Self {
    Self(AtomicU32::new(0))
  }

  fn load(&self) -> u32 {
    self.0.load(Ordering::Acquire)
  }

  /// Returns the status word (Pekko's `currentStatus`).
  pub(crate) fn current(&self) -> u32 {
    self.load()
  }

  /// Returns the status word as a pure domain value.
  pub(crate) fn word(&self) -> MailboxStatusWord {
    MailboxStatusWord::from_raw(self.load())
  }

  pub(crate) fn is_closed(&self) -> bool {
    self.word().is_closed()
  }

  /// Returns whether the scheduled bit is set (Pekko's `isScheduled`).
  pub(crate) fn is_scheduled(&self) -> bool {
    Self::is_scheduled_in(self.load())
  }

  /// Returns whether the status word `status` has the scheduled bit set
  /// (Pekko's `Mailbox.isScheduled`, `(currentStatus & Scheduled) != 0`).
  pub(crate) const fn is_scheduled_in(status: u32) -> bool {
    MailboxStatusWord::from_raw(status).is_scheduled()
  }

  /// Returns whether the "has system messages" flag is up.
  pub(crate) fn has_system_messages(&self) -> bool {
    self.word().has_system_messages()
  }

  /// Returns whether the suspend count is above zero (Pekko's
  /// `isSuspended`).
  pub(crate) fn is_suspended(&self) -> bool {
    self.word().is_suspended()
  }

  /// Returns the number of suspends that still wait for an answer.
  pub(crate) fn suspend_count(&self) -> usize {
    self.word().suspend_count() as usize
  }

  /// Returns whether a run may take a normal message: open and not suspended
  /// (Pekko's `shouldProcessMessage`).
  pub(crate) fn should_process_message(&self) -> bool {
    self.word().should_process_message()
  }

  /// Returns whether a run would have work, given what the queues hold
  /// (Pekko's `canBeScheduledForExecution` without the hints): an open
  /// mailbox runs for any message, a suspended one for a system message only,
  /// a closed one never. The status is read once, and each queue is asked
  /// only when the answer depends on it.
  pub(crate) fn can_be_scheduled(
    &self,
    has_messages: impl FnOnce() -> bool,
    has_system_messages: impl FnOnce() -> bool,
  ) -> bool {
    let status = self.word();
    if status.is_closed() {
      status.can_be_scheduled(false, false)
    } else if status.is_suspended() {
      status.can_be_scheduled(false, has_system_messages())
    } else {
      let normal = has_messages();
      status.can_be_scheduled(normal, !normal && has_system_messages())
    }
  }

  /// Sets the scheduled bit with one `fetch_or`, and returns whether this
  /// call turned it on in an open mailbox. Only that caller submits the
  /// mailbox to the pool.
  pub(crate) fn set_as_scheduled(&self) -> bool {
    let prev = self.0.fetch_or(MailboxStatusWord::SCHEDULED, Ordering::AcqRel);
    MailboxStatusWord::from_raw(prev).set_as_scheduled().1
  }

  /// Clears the scheduled bit at the end of a run (Pekko's `setAsIdle`).
  pub(crate) fn set_as_idle(&self) {
    self.0.fetch_and(!MailboxStatusWord::SCHEDULED, Ordering::AcqRel);
  }

  /// Raises the "has system messages" flag. A sender of a system message
  /// raises it after the enqueue, inside the gate's lock.
  pub(crate) fn raise_system_flag(&self) {
    self.0.fetch_or(MailboxStatusWord::HAS_SYSTEM_MESSAGES, Ordering::AcqRel);
  }

  /// Lowers the flag. A run lowers it before
  /// it empties the system queue; the other order would leave a message that
  /// arrives in between in the queue with the flag down.
  pub(crate) fn clear_system_flag(&self) {
    self.0.fetch_and(!MailboxStatusWord::HAS_SYSTEM_MESSAGES, Ordering::AcqRel);
  }

  /// Adds one to the suspend count and returns whether the mailbox was not
  /// suspended before. A closed mailbox stays as it is and returns `false`.
  pub(crate) fn suspend(&self) -> bool {
    let mut status = self.load();
    loop {
      let word = MailboxStatusWord::from_raw(status);
      if word.is_closed() {
        return false;
      }
      let (next, transitioned) = word.try_suspend().expect("the suspend count of a mailbox overflowed");
      match self.0.compare_exchange_weak(status, next.raw(), Ordering::AcqRel, Ordering::Acquire) {
        | Ok(_) => return transitioned,
        | Err(actual) => status = actual,
      }
    }
  }

  /// Takes one from the suspend count, stopping at zero, and returns whether
  /// the mailbox is no longer suspended. A closed mailbox stays as it is and
  /// returns `false`.
  pub(crate) fn resume(&self) -> bool {
    let mut status = self.load();
    loop {
      let word = MailboxStatusWord::from_raw(status);
      if word.is_closed() {
        return false;
      }
      let (next, unsuspended) = word.resume();
      match self.0.compare_exchange_weak(status, next.raw(), Ordering::AcqRel, Ordering::Acquire) {
        | Ok(_) => return unsuspended,
        | Err(actual) => status = actual,
      }
    }
  }

  /// Sets the closed bit and returns whether this call closed the mailbox.
  pub(crate) fn become_closed(&self) -> bool {
    let prev = self.0.fetch_or(MailboxStatusWord::CLOSED, Ordering::AcqRel);
    MailboxStatusWord::from_raw(prev).become_closed().1
  }
}
