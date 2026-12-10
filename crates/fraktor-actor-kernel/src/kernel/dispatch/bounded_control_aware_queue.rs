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

//! A bounded queue that hands out control messages before the others.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;

use crate::kernel::dispatch::ClassifiedEnvelope;
use crate::kernel::dispatch::MessagePriority;
use crate::kernel::dispatch::MessageQueue;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::sync::LockCell;
use fraktor_actor_port::sync::LockFactory;

/// Two first-in, first-out queues sharing a combined capacity limit: control
/// messages, which go out first, and the rest.
///
/// Mirrors `org.apache.pekko.dispatch.BoundedControlAwareMailbox` with a push
/// time-out of zero: when the combined count of control and ordinary messages
/// reaches `capacity`, a new envelope is handed back at once so the mailbox
/// sends it to dead letters.
///
/// The predicate runs in [`classify`](super::MessageQueue::classify), outside
/// every lock (invariant I16).
use core::mem;
pub struct BoundedControlAwareQueue {
  capacity: usize,
  is_control: Box<dyn Fn(&Message) -> bool + Send + Sync>,
  queues: LockCell<Queues>,
}

const CONTROL: MessagePriority = MessagePriority::new(0);
const NORMAL: MessagePriority = MessagePriority::new(1);

#[derive(Default)]
struct Queues {
  control: VecDeque<Envelope>,
  normal: VecDeque<Envelope>,
}

impl BoundedControlAwareQueue {
  /// Creates an empty queue that holds at most `capacity` envelopes in total
  /// and sends the messages `is_control` accepts ahead of the others. A
  /// capacity of 0 rejects every envelope.
  pub fn new(
    capacity: usize,
    is_control: impl Fn(&Message) -> bool + Send + Sync + 'static,
    locks: &dyn LockFactory,
  ) -> Self {
    Self {
      capacity,
      is_control: Box::new(is_control),
      queues: LockCell::new(locks.new_lock(), "BoundedControlAwareQueue::queues", Queues::default()),
    }
  }
}

impl MessageQueue for BoundedControlAwareQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    let priority = if (self.is_control)(envelope.message()) { CONTROL } else { NORMAL };
    ClassifiedEnvelope::new(envelope, priority)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    let control = envelope.priority() == CONTROL;
    let envelope = envelope.into_envelope();
    let capacity = self.capacity;
    self.queues.with(|queues| {
      if queues.control.len() + queues.normal.len() < capacity {
        if control {
          queues.control.push_back(envelope);
        } else {
          queues.normal.push_back(envelope);
        }
        Ok(())
      } else {
        Err(envelope)
      }
    })
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.queues.with(|queues| queues.control.pop_front().or_else(|| queues.normal.pop_front()))
  }

  fn has_messages(&self) -> bool {
    self.queues.with(|queues| !queues.control.is_empty() || !queues.normal.is_empty())
  }

  fn number_of_messages(&self) -> usize {
    self.queues.with(|queues| queues.control.len() + queues.normal.len())
  }

  fn drain(&self) -> Vec<Envelope> {
    let queues = self.queues.with(mem::take);
    queues.control.into_iter().chain(queues.normal).collect()
  }
}
