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

//! `graceful_stop`, after `org.apache.pekko.pattern.GracefulStopSupport`.

use alloc::boxed::Box;
use core::time::Duration;

use crate::kernel::actor::PoisonPill;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::message::Message;
use crate::kernel::pattern::graceful_stop_future::stopped;
use crate::kernel::pattern::{AskDeadline, AskTimer, GracefulStopFuture};
use crate::kernel::timeout::Timeout;

#[cfg(test)]
#[path = "graceful_stop_test.rs"]
mod tests;

/// Stops `target` with a `PoisonPill` and returns a future that completes
/// with `true` once it has terminated, or with
/// [`AskError::AskTimedOut`](crate::kernel::pattern::AskError::AskTimedOut)
/// if it has not within `timeout`.
///
/// Mirrors `org.apache.pekko.pattern.gracefulStop(target, timeout)`.
pub fn graceful_stop(target: &ActorRef, timeout: Duration) -> GracefulStopFuture {
  graceful_stop_with(target, timeout, Message::new(PoisonPill))
}

/// Stops `target` with `stop_message` instead of a `PoisonPill`.
///
/// Mirrors `gracefulStop(target, timeout, stopMessage)`
/// (`GracefulStopSupport.scala:59-69`): a temporary reference watches
/// `target`, `stop_message` is sent without a sender, and the target's
/// `Terminated` completes the future. A target that has already stopped
/// answers the watch with its `Terminated` at once, which gives `true` when it
/// arrives before the deadline; a zero or very short timeout may still expire
/// first. When the future settles
/// in any other way, the temporary reference stops watching `target` then,
/// and at the timeout at the latest, without waiting for a caller to read
/// the result.
/// Pekko sends the stop message from `noSender`; the port sends it from a
/// no-op reference, as `AskFuture::pipe_to` does.
///
/// As Pekko's documentation warns, a `true` result does not mean the parent
/// has processed the termination: the stop and the release of the target's
/// name to its parent are separate, so creating a child under the same name
/// right after the result may still be refused.
pub fn graceful_stop_with(target: &ActorRef, timeout: Duration, stop_message: Message) -> GracefulStopFuture {
  graceful_stop_on(target, timeout, stop_message, AskTimer::LINKED)
}

/// `graceful_stop_with` on `timer`, the deadline timer that settles a stop
/// nobody reads.
pub(crate) fn graceful_stop_on(
  target: &ActorRef,
  timeout: Duration,
  stop_message: Message,
  timer: AskTimer,
) -> GracefulStopFuture {
  let prefix = target.path().name().replace('/', "_");
  let mut watcher = None;
  let deadline = AskDeadline::from_timeout(Timeout::new(timeout), target, stop_message.payload_type_name());
  let handle = target.start_ask_with(&prefix, deadline, timer, |replier| {
    drop(target.send_system_message(SystemMessage::Watch { watchee: target.clone(), watcher: replier.clone() }));
    let no_sender = target.replier("graceful-stop", |_sender: &ActorRef, _message: Message| {});
    target.send_message(stop_message, no_sender);
    watcher = Some(replier);
  });
  let watcher = watcher.unwrap_or_else(|| unreachable!("start_ask_with hands the temporary reference to the send"));
  let unwatched = target.clone();
  handle.on_settle(Box::new(move |outcome| {
    if !matches!(stopped(&unwatched, outcome), Ok(true)) {
      drop(unwatched.send_system_message(SystemMessage::Unwatch { watchee: unwatched.clone(), watcher }));
    }
  }));
  GracefulStopFuture::new(handle, target.clone())
}
