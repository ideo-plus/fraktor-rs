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

//! The senders of normal messages that are between the closed check and
//! the queue of one mailbox (#2325).

use core::hint;

use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::dispatch::MailboxStatus;

#[cfg(test)]
#[path = "sender_admissions_test.rs"]
mod tests;

/// Counts the senders that put a normal message on a mailbox's queue
/// without taking its gate, as `specs/mailbox_send_admission.qnt` writes.
///
/// A sender announces itself, then reads whether the mailbox is closed, and
/// only an open mailbox lets it on to the queue; it retires once its
/// envelope is on the queue. A close turns the mailbox closed, then waits
/// until every announced sender has retired, and only then drains the
/// queue. The announcement, the closed check, the close, and the closer's
/// read of the count are all sequentially consistent, so either the sender
/// sees the mailbox closed or the closer sees the sender announced: an
/// envelope never reaches the queue after the drain.
pub(crate) struct SenderAdmissions(AtomicUsize);

impl SenderAdmissions {
  pub(crate) const fn new() -> Self {
    Self(AtomicUsize::new(0))
  }

  /// Announces a sender. Every announcement is followed by one
  /// [`retire`](Self::retire).
  pub(crate) fn announce(&self) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }

  /// Returns whether an announced sender may put its envelope on the queue:
  /// the mailbox `status` is still open.
  pub(crate) fn admits(status: &MailboxStatus) -> bool {
    !status.is_closed_for_senders()
  }

  /// Retires an announced sender, once its envelope is on the queue or it
  /// found the mailbox closed.
  pub(crate) fn retire(&self) {
    self.0.fetch_sub(1, Ordering::SeqCst);
  }

  /// Lets a sender put `value` on the queue with `enqueue` while the mailbox
  /// `status` is open, and hands `value` back once it is closed. The sender
  /// retires on every way out, an unwind of `enqueue` included, so a close
  /// never waits for it forever.
  pub(crate) fn admit<T, R>(&self, status: &MailboxStatus, value: T, enqueue: impl FnOnce(T) -> R) -> Result<R, T> {
    struct Retire<'a>(&'a SenderAdmissions);
    impl Drop for Retire<'_> {
      fn drop(&mut self) {
        self.0.retire();
      }
    }
    self.announce();
    let _retire = Retire(self);
    if Self::admits(status) {
      Ok(enqueue(value))
    } else {
      Err(value)
    }
  }

  /// Returns whether no announced sender is left.
  pub(crate) fn all_retired(&self) -> bool {
    self.0.load(Ordering::SeqCst) == 0
  }

  /// Waits, after the mailbox has turned closed, until every announced
  /// sender has retired. Between the two a sender only puts its envelope
  /// on the queue, as it did inside the gate before (#2325).
  pub(crate) fn await_retired(&self) {
    while !self.all_retired() {
      hint::spin_loop();
    }
  }
}
