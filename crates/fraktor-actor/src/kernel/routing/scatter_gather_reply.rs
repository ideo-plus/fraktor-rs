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

use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::actor::{DeadLetter, IllegalStateException, Status, SuppressedDeadLetter};
use crate::kernel::actor_path::ActorPath;
use crate::kernel::actor_ref::{next_actor_id, ActorRef};
use crate::kernel::executor::{ShardBoundary, SharedTables};
use crate::kernel::message::{Envelope, Message};
use crate::kernel::routing::{AskTimeoutException, ScatterGatherRequest};
use crate::kernel::sync::{Arc, Weak};

/// A routee's temporary reply address. Its ask completes independently of
/// other routees' asks, even when the shared request already has a winner.
pub(crate) struct ScatterGatherReply {
  completed: Arc<AtomicBool>,
  request: Weak<ScatterGatherRequest>,
  system: Weak<SharedTables>,
  deadline: (Duration, u64),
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
    let completed = Arc::new(AtomicBool::new(false));
    let expire = {
      let request = request.clone();
      let completed = completed.clone();
      Box::new(move || {
        if !completed.swap(true, Ordering::AcqRel) {
          let millis = within.as_millis();
          let cause = AskTimeoutException::new(format!(
            "Ask timed out on [{target}] after [{millis} ms]. Message of type [{message_type}]. \
             A typical reason for `AskTimeoutException` is that the recipient actor didn't send a reply."
          ));
          request.complete(Message::new(Status::failure(cause)));
        }
      })
    };
    let Some(deadline) = system.arm_scatter_gather_timeout(within, expire) else {
      let cause = IllegalStateException::new(String::from("Scatter-gather requires a running system with a clock"));
      request.complete(Message::new(Status::failure(cause)));
      return None;
    };
    let dead_letters = request.dead_letters().clone();
    let id = next_actor_id();
    let path =
      ActorPath::from_root(dead_letters.path().root().clone()).with_child("temp").with_child(&format!("ask-${id}"));
    let boundary: Box<dyn ShardBoundary> = Box::new(Self {
      completed,
      request: Arc::downgrade(request),
      system: Arc::downgrade(system),
      deadline,
      dead_letters,
    });
    Some(ActorRef::new(id, 0, Arc::new(path), Arc::from(boundary)))
  }
}

impl ShardBoundary for ScatterGatherReply {
  fn post(&self, envelope: Envelope) {
    let (recipient, message, sender) = envelope.into_parts();
    // The timer may own the last strong reference to the request.
    let request = self.request.upgrade();
    if self.completed.swap(true, Ordering::AcqRel) {
      if message.is::<DeadLetter>() || message.is::<SuppressedDeadLetter>() {
        return;
      }
      if let Some(recipient) = recipient {
        self.dead_letters.tell(DeadLetter::from_message(message, sender, recipient), self.dead_letters.clone());
      }
      return;
    }
    if let Some(system) = self.system.upgrade() {
      system.cancel_scatter_gather_timeout(self.deadline);
    }
    if let Some(request) = request {
      let success = message.downcast_ref::<Status>().and_then(Status::value).cloned();
      request.complete(success.unwrap_or(message));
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
    self.completed.store(true, Ordering::Release);
  }
}
