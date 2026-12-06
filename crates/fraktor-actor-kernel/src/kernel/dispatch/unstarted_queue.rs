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

//! The queue of an attached actor before its guardian builds the real one.

use alloc::vec::Vec;
use core::time::Duration;

use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::dispatch::ClassifiedEnvelope;
use crate::kernel::dispatch::MessageQueue;
use crate::kernel::dispatch::MessageQueueFactory;
use crate::kernel::dispatch::UnboundedQueue;
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, SpinLockFactory};
use fraktor_actor_port::PanicPayload;

/// The queue of an actor that `attachChild` created, until its guardian
/// takes the `Supervise` and builds the queue the actor's mailbox type
/// names (Pekko's `UnstartedCell`, `RepointableActorRef.scala:192-305`).
///
/// Until then it keeps what is sent, in order, in a queue without bound,
/// as `UnstartedCell` does. [`build_and_move`](Self::build_and_move) calls
/// the factory in the guardian's turn, as `newCell` does inside `point`
/// (`RepointableActorRef.scala:112-121`), and moves the kept envelopes into
/// the built queue before it takes over (`UnstartedCell.replaceWith`).
pub(crate) struct UnstartedQueue {
  buffer: UnboundedQueue,
  factory: Arc<dyn MessageQueueFactory>,
  real: spin::Once<Arc<dyn MessageQueue>>,
  failed: AtomicBool,
}

impl UnstartedQueue {
  /// A queue that waits to build its real queue with `factory`.
  pub(crate) fn new(factory: Arc<dyn MessageQueueFactory>) -> Self {
    Self {
      buffer: UnboundedQueue::new(&SpinLockFactory),
      factory,
      real: spin::Once::new(),
      failed: AtomicBool::new(false),
    }
  }

  /// Returns whether the real queue has taken over.
  pub(crate) fn is_pointed(&self) -> bool {
    self.real.is_completed()
  }

  /// Returns whether the factory threw when the guardian built the queue.
  pub(crate) fn has_failed(&self) -> bool {
    self.failed.load(Ordering::Acquire)
  }

  /// Builds the real queue with the factory. A factory that throws leaves a
  /// queue without bound and hands back what it threw, as `initWithFailure`
  /// gives the cell an `UnboundedMailbox` (`dungeon/Dispatch.scala:117-125`).
  fn build(&self) -> (Arc<dyn MessageQueue>, Option<PanicPayload>) {
    match crate::kernel::execution_host::catch_unwind(|| self.factory.create_queue(&SpinLockFactory)) {
      | Ok(queue) => (queue, None),
      | Err(payload) => {
        self.failed.store(true, Ordering::Release);
        (Arc::new(UnboundedQueue::new(&SpinLockFactory)), Some(payload))
      },
    }
  }

  /// Builds the real queue and moves what was kept into it, in order, before
  /// it takes over (`UnstartedCell.replaceWith`,
  /// `RepointableActorRef.scala:211-238`). Does nothing once the real queue
  /// has taken over.
  ///
  /// `in_gate` runs its work inside the mailbox's gate. Each kept envelope is
  /// classified by the real queue outside the gate (invariant I16; a panic
  /// there drops the envelope) and handed to `offer`, which puts it on the
  /// real queue inside the gate as a send would, or hands it back when the
  /// queue has no room or the mailbox has closed; `refused` takes what comes
  /// back. Envelopes sent while the move runs are kept and moved after the
  /// earlier ones, and the real queue takes over inside the gate once nothing
  /// is kept, so the order holds.
  ///
  /// Returns what the factory threw, for the actor's `Create` to raise.
  pub(crate) fn build_and_move(
    &self,
    in_gate: impl Fn(&mut dyn FnMut()),
    offer: impl Fn(&dyn MessageQueue, ClassifiedEnvelope) -> Option<Envelope>,
    mut refused: impl FnMut(Envelope),
  ) -> Option<PanicPayload> {
    if self.is_pointed() {
      return None;
    }
    let (real, failure) = self.build();
    loop {
      let mut kept = Vec::new();
      in_gate(&mut || {
        kept = self.buffer.drain();
        if kept.is_empty() {
          self.real.call_once(|| Arc::clone(&real));
        }
      });
      if kept.is_empty() {
        return failure;
      }
      for envelope in kept {
        let Ok(classified) = crate::kernel::execution_host::catch_unwind(|| real.classify(envelope)) else {
          continue;
        };
        if let Some(envelope) = offer(real.as_ref(), classified) {
          refused(envelope);
        }
      }
    }
  }

  fn current(&self) -> &dyn MessageQueue {
    match self.real.get() {
      | Some(real) => real.as_ref(),
      | None => &self.buffer,
    }
  }
}

impl MessageQueue for UnstartedQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.current().classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.current().enqueue_classified(envelope)
  }

  fn wait_for_room(&self, spent: &mut Duration) -> bool {
    self.current().wait_for_room(spent)
  }

  fn wake_waiting_senders(&self) {
    self.current().wake_waiting_senders();
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.current().dequeue()
  }

  fn has_messages(&self) -> bool {
    self.current().has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.current().number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.current().drain()
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    self.current().enqueue_first(envelopes)
  }
}
