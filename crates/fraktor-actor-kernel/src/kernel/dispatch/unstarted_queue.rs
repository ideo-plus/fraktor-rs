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

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::time::Duration;

use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::dispatch::ClassifiedEnvelope;
use crate::kernel::dispatch::MessageQueue;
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
  build: Box<dyn Fn() -> Arc<dyn MessageQueue> + Send + Sync>,
  real: spin::Once<Arc<dyn MessageQueue>>,
  moving: AtomicBool,
  failed: AtomicBool,
}

impl UnstartedQueue {
  /// A queue that waits to build its real queue with `build`, which may
  /// throw when it calls a queue factory of the user's.
  pub(crate) fn new(build: Box<dyn Fn() -> Arc<dyn MessageQueue> + Send + Sync>) -> Self {
    Self {
      buffer: UnboundedQueue::new(&SpinLockFactory),
      build,
      real: spin::Once::new(),
      moving: AtomicBool::new(false),
      failed: AtomicBool::new(false),
    }
  }

  /// Returns whether the real queue has taken over and holds everything
  /// that was kept.
  pub(crate) fn is_pointed(&self) -> bool {
    self.real.is_completed() && !self.is_moving()
  }

  /// Returns whether the real queue was built, moved into or not yet.
  pub(crate) fn has_real(&self) -> bool {
    self.real.is_completed()
  }

  /// Returns whether what was kept is being moved into the real queue. A
  /// sender then offers again once the move is done, as a send to Pekko's
  /// `UnstartedCell` waits for the lock `replaceWith` holds.
  pub(crate) fn is_moving(&self) -> bool {
    self.moving.load(Ordering::Acquire)
  }

  /// Returns whether the factory threw when the guardian built the queue.
  pub(crate) fn has_failed(&self) -> bool {
    self.failed.load(Ordering::Acquire)
  }

  /// Builds the real queue with the factory. A factory that throws leaves a
  /// queue without bound and hands back what it threw, as `initWithFailure`
  /// gives the cell an `UnboundedMailbox` (`dungeon/Dispatch.scala:117-125`).
  fn build(&self) -> (Arc<dyn MessageQueue>, Option<PanicPayload>) {
    match crate::kernel::execution_host::catch_unwind(|| (self.build)()) {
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
  /// `in_gate` runs its work inside the mailbox's gate, where everything
  /// kept is taken at once and the move begins. Each taken envelope is
  /// classified by the real queue outside the gate (invariant I16; a panic
  /// there drops the envelope) and handed to `offer`, which puts it on the
  /// real queue inside the gate as a send would, or hands it back when the
  /// queue has no room or the mailbox has closed; `refused` takes what comes
  /// back. While the move runs, senders offer again
  /// ([`is_moving`](Self::is_moving)), so a send that keeps coming cannot
  /// hold the move up and goes behind what was kept.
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
    let mut kept = Vec::new();
    in_gate(&mut || {
      kept = self.buffer.drain();
      self.moving.store(true, Ordering::Release);
      self.real.call_once(|| Arc::clone(&real));
    });
    for envelope in kept {
      let Ok(classified) = crate::kernel::execution_host::catch_unwind(|| real.classify(envelope)) else {
        continue;
      };
      if let Some(envelope) = offer(real.as_ref(), classified) {
        refused(envelope);
      }
    }
    in_gate(&mut || self.moving.store(false, Ordering::Release));
    failure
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
