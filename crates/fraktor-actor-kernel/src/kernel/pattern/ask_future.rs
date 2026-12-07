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

//! The future that an `ask` completes and the `ask` that creates it, on top
//! of the kernel's ask protocol (`ask_protocol`). The protocol keeps its
//! watchers' deadline on the deadline timer the final binary links
//! (`AskTimer::LINKED`, #931 S10, A2), so the kernel builds the asks without
//! the standard library (#950).

use alloc::string::String;
use core::fmt;
use core::time::Duration;

use crate::kernel::actor::ActorSelection;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::message::Message;
use crate::kernel::pattern::{AskDeadline, AskError, AskFailure, AskHandle, AskTimer, NonPositiveAskTimeoutError};
use crate::kernel::routing::AskTimeoutException;
use crate::kernel::sync::Arc;
use crate::kernel::timeout::Timeout;

#[cfg(test)]
#[path = "ask_future_test.rs"]
mod tests;

/// The outcome of an `ask`, readable from the thread that waits for it.
///
/// Mirrors `org.apache.pekko.pattern.ask`, which pairs each question with a
/// temporary actor and completes a `Future` when the reply arrives. The port
/// uses a temporary function reference as the sender and stores the reply in a
/// slot that the waiting thread observes. The kernel's ask protocol keeps the
/// slot; this type is the user's handle on it.
pub struct AskFuture {
  handle: AskHandle,
}

impl AskFuture {
  const fn new(handle: AskHandle) -> Self {
    Self { handle }
  }

  /// Returns whether the ask has completed with a reply, a failure, or a timeout.
  #[must_use]
  pub fn is_completed(&self) -> bool {
    self.handle.is_completed()
  }

  /// Waits for the reply using `max` as the waiting limit.
  ///
  /// # Panics
  ///
  /// Panics if the wait or the ask expires before a reply is returned.
  #[must_use]
  pub fn await_result(&self, max: Duration) -> Message {
    match self.try_await_result(max) {
      | Ok(message) => message,
      | Err(AskError::WaitTimedOut) => panic!("timeout ({max:?}) during ask while waiting for a reply"),
      | Err(error @ AskError::AskTimedOut(_)) => panic!("{error}"),
      | Err(AskError::Failed(cause)) => panic!("ask failed: {cause}"),
    }
  }

  /// Waits for a reply and distinguishes the ask deadline from the wait limit.
  ///
  /// A wait timeout does not cancel the ask. When an ask has its own deadline,
  /// a reply that arrives after this wait's limit can still be read by a later wait.
  /// If this wait drives the actor, it can only return after the current step finishes.
  ///
  /// # Errors
  ///
  /// Returns [`AskError::WaitTimedOut`] when this wait's limit passes first,
  /// [`AskError::AskTimedOut`] when the ask's own deadline passed, and
  /// [`AskError::Failed`] when the ask completed with a failure.
  pub fn try_await_result(&self, max: Duration) -> Result<Message, AskError> {
    self.handle.try_await_result(max).map_err(|failure| match failure {
      | AskFailure::AskTimedOut(cause) => AskError::AskTimedOut(cause),
      | AskFailure::WaitTimedOut => AskError::WaitTimedOut,
      | AskFailure::Failed(cause) => AskError::Failed(cause),
    })
  }

  /// Sends the result to `recipient` once the ask has one.
  ///
  /// Mirrors `org.apache.pekko.pattern.PipeToSupport.pipeTo`: the reply is
  /// forwarded from `recipient`'s perspective as a message, and a failure,
  /// the ask's expiry included, as a [`Status::failure`](crate::kernel::actor::Status::failure)
  /// of its cause. A result the ask already has is sent at once; the expiry
  /// of an ask with a deadline is sent at the deadline, whether or not anyone
  /// waits on the ask. Pekko defaults the sender to
  /// `ActorRef.noSender`, so the recipient reads its system's dead letters as
  /// the sender and a reply reaches dead letters.
  pub fn pipe_to(&self, recipient: ActorRef) {
    self.handle.pipe_to(recipient);
  }
}

impl fmt::Debug for AskFuture {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("AskFuture").field("completed", &self.is_completed()).finish()
  }
}

impl ActorRef {
  /// Sends `message` and waits for the first reply addressed to the sender.
  ///
  /// Mirrors `org.apache.pekko.pattern.AskableActorRef.?`: a temporary reply
  /// handle is the sender, the question is sent with it, and the returned
  /// future completes when the actor replies to that sender. The temporary
  /// handle is a function reference, so the reply fills the slot before the
  /// replying actor returns, which is why the caller can observe completion
  /// straight after the send.
  ///
  /// A recipient that has already been terminated (dead letters, a path that
  /// resolved to no actor, or a stopped actor) still gets the message, with
  /// no sender to reply to, and the ask fails at once with
  /// [`AskError::AskTimedOut`].
  pub fn ask<M: core::any::Any + Send + Sync>(&self, message: M) -> AskFuture {
    let message = Message::new(message);
    if self.is_terminated() {
      return self.ask_terminated(message);
    }
    self.start_ask(message, AskDeadline::Unspecified)
  }

  /// Sends a question whose result expires after `timeout`, independently
  /// of how long any caller waits for it.
  ///
  /// A deadline beyond the range of the wait clock does not expire within the
  /// clock's range. Each caller's waiting limit still applies.
  ///
  /// Mirrors `AskableActorRef.internalAsk`: a zero `timeout` fails the ask with
  /// [`NonPositiveAskTimeoutError`] without sending the question, unless the
  /// recipient has already been terminated, which fails it as
  /// [`ask`](Self::ask) does.
  pub fn ask_with_timeout<M: core::any::Any + Send + Sync>(&self, message: M, timeout: Timeout) -> AskFuture {
    let message = Message::new(message);
    if self.is_terminated() {
      return self.ask_terminated(message);
    }
    let message_type = message.payload_type_name();
    if timeout.duration().is_zero() {
      return AskFuture::new(AskHandle::not_sent(Arc::new(NonPositiveAskTimeoutError::new(self, message_type))));
    }
    self.start_ask(message, AskDeadline::from_timeout(timeout, self, message_type))
  }

  /// Sends the question to this recipient, which has already been terminated,
  /// from no sender, and fails the ask at once with
  /// [`AskTimeoutException`], as Pekko's `internalAsk` does.
  fn ask_terminated(&self, message: Message) -> AskFuture {
    let cause = AskTimeoutException::recipient_terminated(self, message.payload_type_name());
    self.tell(message, self.no_sender());
    AskFuture::new(AskHandle::recipient_terminated(cause))
  }

  fn start_ask(&self, message: Message, deadline: AskDeadline) -> AskFuture {
    let prefix = self.path().name().replace('/', "_");
    AskFuture::new(self.start_ask_with(&prefix, deadline, AskTimer::LINKED, |replier| self.tell(message, replier)))
  }
}

impl ActorSelection {
  /// Sends `message` to this selection and waits for the first reply addressed
  /// to the temporary sender.
  ///
  /// Mirrors `org.apache.pekko.pattern.AskableActorSelection.?`: a temporary
  /// reply handle is passed as the sender to [`ActorSelection::tell`], and the
  /// returned future completes when the first matching actor replies.
  pub fn ask<M: core::any::Any + Send + Sync>(&self, message: M) -> AskFuture {
    AskFuture::new(self.anchor().start_ask_with(
      &self.temp_name_prefix(),
      AskDeadline::Unspecified,
      AskTimer::LINKED,
      |replier| self.tell(message, replier),
    ))
  }

  /// Sends a question to this selection whose result expires after `timeout`,
  /// independently of how long any caller waits for it.
  ///
  /// A zero timeout fails the ask with [`NonPositiveAskTimeoutError`] and
  /// sends nothing, as Pekko's `AskableActorSelection.internalAsk` does.
  /// Asked through a system that has terminated, the ask fails at once with
  /// [`ScheduleError::SchedulerShutDown`](crate::kernel::scheduler::ScheduleError::SchedulerShutDown)
  /// and sends nothing, where Pekko's `scheduleOnce` throws
  /// `IllegalStateException` on the stopped scheduler. This holds while the
  /// terminated system is still held: once every handle on it has been
  /// dropped, the ask no longer finds it, sends the question as to a live
  /// system and expires at its deadline.
  /// A deadline beyond the range of the wait clock does not expire within the
  /// clock's range. Each caller's waiting limit still applies.
  pub fn ask_with_timeout<M: core::any::Any + Send + Sync>(&self, message: M, timeout: Timeout) -> AskFuture {
    let message = Message::new(message);
    let message_type = message.payload_type_name();
    if timeout.duration().is_zero() {
      return AskFuture::new(AskHandle::not_sent(Arc::new(NonPositiveAskTimeoutError::new(self, message_type))));
    }
    let deadline = AskDeadline::from_timeout(timeout, self, message_type);
    AskFuture::new(
      self
        .anchor()
        .start_ask_with(&self.temp_name_prefix(), deadline, AskTimer::LINKED, |replier| self.tell(message, replier)),
    )
  }

  /// The name prefix of an ask's temporary handle: the selection's path with
  /// `/` replaced by `_`, URL-encoded as Pekko's `AskableActorSelection` does
  /// with `URLEncoder.encode(pathString.replace("/", "_"), UTF_8)`.
  fn temp_name_prefix(&self) -> String {
    let mut prefix = String::new();
    for byte in self.path().to_string_without_address().replace('/', "_").bytes() {
      match byte {
        | b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'.' | b'-' | b'*' | b'_' => prefix.push(char::from(byte)),
        | b' ' => prefix.push('+'),
        | _ => {
          const HEX: &[u8; 16] = b"0123456789ABCDEF";
          prefix.push('%');
          prefix.push(char::from(HEX[usize::from(byte >> 4)]));
          prefix.push(char::from(HEX[usize::from(byte & 0x0F)]));
        },
      }
    }
    prefix
  }
}
