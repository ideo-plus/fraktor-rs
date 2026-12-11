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

//! The envelope a typed message travels in through the kernel.

use core::ptr;

use fraktor_actor_kernel::kernel::message::Message;
use spin::Mutex;

use crate::internal::adapter::LentMessage;

#[cfg(test)]
#[path = "carried_message_test.rs"]
mod tests;

/// A typed message on its way through the kernel, taken out once.
///
/// The kernel carries a message as a value that is `Send + Sync` and can be
/// read only by reference, while a typed actor takes its messages by value
/// and asks only `Send` of them. The actor that receives the envelope takes
/// the message out; every other holder of the envelope, such as the dead
/// letters of an actor that has stopped, finds the message still inside.
pub(crate) struct CarriedMessage<T> {
  message: Mutex<Option<T>>,
}

impl<T: Send + 'static> CarriedMessage<T> {
  /// Gives the kernel the envelope with the enclosed type for dead letter logs.
  pub(crate) fn into_message(self) -> Message {
    Message::with_unwrapped_type::<_, T>(self)
  }
}

impl<T> CarriedMessage<T> {
  /// Puts `message` in an envelope.
  pub(crate) const fn new(message: T) -> Self {
    Self { message: Mutex::new(Some(message)) }
  }

  /// Returns an envelope whose message has already been taken.
  ///
  /// A behavior takes its message by value, so once it has answered
  /// `unhandled` the actor no longer holds the message: the
  /// `UnhandledMessage` it publishes carries this envelope.
  pub(crate) const fn empty() -> Self {
    Self { message: Mutex::new(None) }
  }

  /// Takes the message out, leaving the envelope empty.
  pub(crate) fn take(&self) -> Option<T> {
    self.message.lock().take()
  }

  /// Puts a message taken out with [`take`](Self::take) back into the
  /// envelope, which is empty since then.
  pub(crate) fn put_back(&self, message: Option<T>) {
    let mut slot = self.message.lock();
    debug_assert!(slot.is_none(), "the envelope was refilled while its message was out");
    *slot = message;
  }
}

/// Two envelopes carry the same message when their messages are equal.
///
/// `watch_with` hands the kernel the message in an envelope, and the kernel
/// compares a second registration with the first one by this equality, as
/// Pekko's `checkWatchingSame` compares the messages with `!=`.
///
/// The messages are taken out of their envelopes, compared with no lock held,
/// and put back when the lent messages are dropped, even if `T::eq` panics,
/// so `T::eq` never runs inside a lock. The two envelopes are
/// the watcher's registered notice and the one it is registering now; only
/// the watching actor reaches them while it runs `watch_with`, so no one
/// sees them empty in between.
impl<T: PartialEq> PartialEq for CarriedMessage<T> {
  fn eq(&self, other: &Self) -> bool {
    if ptr::eq(self, other) {
      return true;
    }
    let mine = LentMessage::lend(self);
    let theirs = LentMessage::lend(other);
    mine.message() == theirs.message()
  }
}
