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

use alloc::{boxed::Box, format, string::String, vec::Vec};
use core::time::Duration;

use crate::kernel::actor::{
  ActorKilledException, DeadLetter, IllegalStateException, Status, SuppressedDeadLetter, Terminated,
};
use crate::kernel::actor_path::ActorPath;
use crate::kernel::actor_ref::{next_actor_id, ActorRef, SystemRoute};
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::executor::{ScatterGatherTimeoutEnd, ScatterGatherTimeoutKey, ShardBoundary, SharedTables};
use crate::kernel::message::{Envelope, Message};
use crate::kernel::routing::{AskTimeoutException, ScatterGatherRequest};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
use fraktor_actor_port::sync::LockFactory;

type ReplyWatchers = Vec<(ActorRef, ActorRef)>;

/// Owned by the deadline until reply, expiry, or close. The addresses held
/// by the watch registrations only refer back to this state weakly.
struct PendingReply {
  request: Arc<ScatterGatherRequest>,
  watchers: LockCell<Option<ReplyWatchers>>,
}

impl PendingReply {
  fn new(request: Arc<ScatterGatherRequest>) -> Self {
    Self { request, watchers: LockCell::new(SpinLockFactory.new_lock(), "PendingReply::watchers", Some(Vec::new())) }
  }

  fn take_watchers(&self) -> Option<ReplyWatchers> {
    self.watchers.with(Option::take)
  }

  fn add_watcher(&self, watchee: &ActorRef, watcher: &ActorRef) -> bool {
    self.watchers.with(|pending| {
      let Some(watchers) = pending else {
        return false;
      };
      if !watchers.iter().any(|(_, registered)| registered == watcher) {
        watchers.push((watchee.clone(), watcher.clone()));
      }
      true
    })
  }

  fn remove_watcher(&self, watcher: &ActorRef) {
    let removed = self.watchers.with(|pending| {
      let watchers = pending.as_mut()?;
      let index = watchers.iter().position(|(_, registered)| registered == watcher)?;
      Some(watchers.remove(index))
    });
    drop(removed);
  }

  fn expire(&self, within: Duration, target: &str, message_type: &'static str) {
    if let Some(watchers) = self.take_watchers() {
      let millis = within.as_millis();
      let cause = AskTimeoutException::new(format!(
        "Ask timed out on [{target}] after [{millis} ms]. Message of type [{message_type}]. \
         A typical reason for `AskTimeoutException` is that the recipient actor didn't send a reply."
      ));
      self.complete(Message::new(Status::failure(cause)), watchers);
    }
  }

  /// Ends the reply address when its system stops first.
  fn close(&self) {
    if let Some(watchers) = self.take_watchers() {
      self.stop(watchers);
    }
  }

  /// Fails the ask with `ActorKilledException("Stopped")` and tells the
  /// watchers, as Pekko's `PromiseActorRef.stop` completes its promise with
  /// `ActorStopResult` and notifies its watchers (`pattern/AskSupport.scala`
  /// L654-678).
  fn stop(&self, watchers: ReplyWatchers) {
    let cause = ActorKilledException::new("Stopped");
    self.complete(Message::new(Status::failure(cause)), watchers);
  }

  fn complete(&self, message: Message, watchers: ReplyWatchers) {
    self.request.complete_with(message, || self.notify_watchers(watchers));
  }

  fn notify_watchers(&self, watchers: ReplyWatchers) {
    if watchers.is_empty() {
      return;
    }
    let catcher = self
      .request
      .dead_letters()
      .dead_letters_owner()
      .and_then(Weak::upgrade)
      .and_then(|system| system.failure_catcher());
    for (watchee, watcher) in watchers {
      let mut notify = || watchee.notify_temporary_reply_termination(&watcher);
      match &catcher {
        | Some(catcher) => drop(catcher.run(&mut notify)),
        | None => notify(),
      }
    }
  }
}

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
    let pending = Arc::new(PendingReply::new(request.clone()));
    let expire = {
      let pending = pending.clone();
      Box::new(move |end: ScatterGatherTimeoutEnd| match end {
        | ScatterGatherTimeoutEnd::Expired => pending.expire(within, &target, message_type),
        | ScatterGatherTimeoutEnd::Closed => pending.close(),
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
      | SystemMessage::Watch { watchee, watcher } if watchee == recipient && watcher != recipient => {
        if !pending.upgrade().is_some_and(|pending| pending.add_watcher(&watchee, &watcher)) {
          watchee.notify_temporary_reply_termination(&watcher);
        }
      },
      | SystemMessage::Unwatch { watchee, watcher } if watchee == recipient && watcher != recipient => {
        if let Some(pending) = pending.upgrade() {
          pending.remove_watcher(&watcher);
        }
      },
      | SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated } => {
        recipient
          .send_message(Message::new(Terminated::new(actor.clone(), existence_confirmed, address_terminated)), actor);
      },
      | SystemMessage::Terminate => {
        if let Some(boundary) = recipient.boundary() {
          boundary.close();
        }
      },
      | _ => {},
    }
  }

  fn finish(&self) -> Option<(Arc<PendingReply>, ReplyWatchers)> {
    let pending = self.pending.upgrade()?;
    let system = self.system.upgrade()?;
    if !system.cancel_scatter_gather_timeout(self.timeout_key) {
      return None;
    }
    let watchers = pending.take_watchers()?;
    Some((pending, watchers))
  }
}

impl ShardBoundary for ScatterGatherReply {
  fn post(&self, envelope: Envelope) {
    let (recipient, message, sender) = envelope.into_parts();
    if let Some((pending, watchers)) = self.finish() {
      let success = message.downcast_ref::<Status>().and_then(Status::value).cloned();
      pending.complete(success.unwrap_or(message), watchers);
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
    if let Some((pending, watchers)) = self.finish() {
      pending.stop(watchers);
    }
  }
}
