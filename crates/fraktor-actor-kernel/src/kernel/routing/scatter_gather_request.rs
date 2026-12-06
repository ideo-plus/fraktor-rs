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

use core::mem;

use crate::kernel::actor_ref::ActorRef;
use crate::kernel::message::Message;
use crate::kernel::sync::{LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

enum Phase {
  Scattering,
  CompletedDuringScatter(Message),
  Waiting(ActorRef),
  Piped,
}

/// The shared result of the individual asks of one routing request.
pub(crate) struct ScatterGatherRequest {
  phase: LockCell<Phase>,
  dead_letters: ActorRef,
}

impl ScatterGatherRequest {
  pub(crate) fn new(dead_letters: ActorRef) -> Self {
    Self {
      phase: LockCell::new(SpinLockFactory.new_lock(), "ScatterGatherRequest::phase", Phase::Scattering),
      dead_letters,
    }
  }

  pub(crate) fn dead_letters(&self) -> &ActorRef {
    &self.dead_letters
  }

  pub(crate) fn complete(&self, message: Message) {
    self.complete_with(message, || {});
  }

  /// Selects the winning result before running the reply endpoint's completion
  /// callback and delivering the winner to the original sender.
  pub(crate) fn complete_with(&self, message: Message, on_completion: impl FnOnce()) {
    let mut message = Some(message);
    let recipient = self.phase.with(|phase| match mem::replace(phase, Phase::Piped) {
      | Phase::Waiting(recipient) => Some(recipient),
      | Phase::Scattering => {
        *phase = Phase::CompletedDuringScatter(message.take().expect("the first reply is available"));
        None
      },
      | previous => {
        *phase = previous;
        None
      },
    });
    on_completion();
    if let (Some(recipient), Some(message)) = (recipient, message) {
      recipient.send_message(message, self.dead_letters.clone());
    }
  }

  /// Connects the sender after all of the questions have been sent.
  pub(crate) fn pipe_to(&self, recipient: ActorRef) {
    let mut recipient = Some(recipient);
    let reply = self.phase.with(|phase| match mem::replace(phase, Phase::Piped) {
      | Phase::CompletedDuringScatter(message) => Some(message),
      | Phase::Scattering => {
        *phase = Phase::Waiting(recipient.take().expect("pipe_to takes the sender once"));
        None
      },
      | _ => unreachable!("a scatter-gather request is piped only once"),
    });
    if let (Some(recipient), Some(message)) = (recipient, reply) {
      recipient.send_message(message, self.dead_letters.clone());
    }
  }
}
