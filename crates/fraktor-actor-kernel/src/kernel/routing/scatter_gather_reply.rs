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

use alloc::{boxed::Box, format, string::String};
use core::time::Duration;

use crate::kernel::actor::{ActorKilledException, DeadLetter, IllegalStateException, Status, SuppressedDeadLetter};
use crate::kernel::actor_path::ActorPath;
use crate::kernel::actor_ref::{next_actor_id, ActorRef, SystemRoute};
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::executor::{ScatterGatherTimeoutEnd, ScatterGatherTimeoutKey, ShardBoundary, SharedTables};
use crate::kernel::message::{Envelope, Message};
use crate::kernel::pattern::{ReplyOutcome, ReplySink, TemporaryReply};
use crate::kernel::routing::{AskTimeoutException, ScatterGatherRequest};
use crate::kernel::sync::{Arc, Weak};

/// Hands a routee's outcome to the shared request of the scatter-gather.
struct GatherSink {
  request: Arc<ScatterGatherRequest>,
}

impl ReplySink for GatherSink {
  fn deliver(&self, outcome: ReplyOutcome, notify: &mut dyn FnMut()) {
    let message = match outcome {
      | ReplyOutcome::Reply(message) => message,
      | ReplyOutcome::TimedOut(cause) => Message::new(Status::failure(cause)),
      | ReplyOutcome::Stopped => Message::new(Status::failure(ActorKilledException::new("Stopped"))),
    };
    self.request.complete_with(message, notify);
  }

  fn guard(&self, notice: &mut dyn FnMut()) {
    let catcher = self
      .request
      .dead_letters()
      .dead_letters_owner()
      .and_then(Weak::upgrade)
      .and_then(|system| system.failure_catcher());
    match catcher {
      | Some(catcher) => drop(catcher.run(notice)),
      | None => notice(),
    }
  }
}

/// Owned by the deadline until reply, expiry, or stop. The addresses held by
/// the watch registrations only refer back to it weakly.
type PendingReply = TemporaryReply<GatherSink>;

/// A routee's temporary reply address. Its ask completes independently of
/// other routees' asks, even when the shared request already has a winner.
pub(crate) struct ScatterGatherReply {
  pending: Weak<PendingReply>,
  system: Weak<SharedTables>,
  timeout_key: ScatterGatherTimeoutKey,
  dead_letters: ActorRef,
}

impl ScatterGatherReply {
  pub(crate) fn start(
    system: &Arc<SharedTables>,
    request: &Arc<ScatterGatherRequest>,
    within: Duration,
    target: String,
    message_type: &'static str,
  ) -> Option<ActorRef> {
    let pending = Arc::new(TemporaryReply::new(GatherSink { request: request.clone() }));
    let expire = {
      let pending = pending.clone();
      Box::new(move |end: ScatterGatherTimeoutEnd| match end {
        | ScatterGatherTimeoutEnd::Expired => {
          let millis = within.as_millis();
          let cause = AskTimeoutException::new(format!(
            "Ask timed out on [{target}] after [{millis} ms]. Message of type [{message_type}]. \
             A typical reason for `AskTimeoutException` is that the recipient actor didn't send a reply."
          ));
          pending.finish(ReplyOutcome::TimedOut(cause));
        },
        | ScatterGatherTimeoutEnd::Closed => {
          pending.stop();
        },
      })
    };
    let Some(timeout_key) = system.arm_scatter_gather_timeout(within, expire) else {
      let cause = IllegalStateException::new(String::from("Scatter-gather requires a running system with a clock"));
      request.complete(Message::new(Status::failure(cause)));
      return None;
    };
    let dead_letters = request.dead_letters().clone();
    let id = next_actor_id();
    let path =
      ActorPath::from_root(dead_letters.path().root().clone()).with_child("temp").with_child(&format!("ask-${id}"));
    let pending = Arc::downgrade(&pending);
    let boundary: Box<dyn ShardBoundary> =
      Box::new(Self { pending: pending.clone(), system: Arc::downgrade(system), timeout_key, dead_letters });
    let route: Box<dyn Fn(SystemMessage, ActorRef) + Send + Sync> =
      Box::new(move |message, recipient| Self::route_system_message(&pending, message, recipient));
    let route: SystemRoute = Arc::from(route);
    Some(ActorRef::for_temporary_reply(id, Arc::new(path), Arc::from(boundary), route))
  }

  fn route_system_message(pending: &Weak<PendingReply>, message: SystemMessage, recipient: ActorRef) {
    match message {
      | SystemMessage::Terminate => {
        if let Some(boundary) = recipient.boundary() {
          boundary.close();
        }
      },
      | message => TemporaryReply::route_system_message(pending.upgrade().as_deref(), message, recipient),
    }
  }

  /// Takes the deadline off the system before a reply or a stop ends the
  /// address. A deadline that is due runs its expiry instead, and the address
  /// has then ended as timed out.
  fn disarm(&self) -> Option<Arc<PendingReply>> {
    let pending = self.pending.upgrade()?;
    let system = self.system.upgrade()?;
    system.cancel_scatter_gather_timeout(self.timeout_key).then_some(pending)
  }
}

impl ShardBoundary for ScatterGatherReply {
  fn post(&self, envelope: Envelope) {
    let (recipient, message, sender) = envelope.into_parts();
    if let Some(pending) = self.disarm() {
      let success = message.downcast_ref::<Status>().and_then(Status::value).cloned();
      pending.finish(ReplyOutcome::Reply(success.unwrap_or(message)));
      return;
    }
    if message.is::<DeadLetter>() || message.is::<SuppressedDeadLetter>() {
      return;
    }
    if let Some(recipient) = recipient {
      self.dead_letters.tell(DeadLetter::from_message(message, sender, recipient), self.dead_letters.clone());
    }
  }

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {
    if let Some(pending) = self.disarm() {
      pending.stop();
    }
  }
}
