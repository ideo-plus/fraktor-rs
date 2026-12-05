// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
// actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala

use std::any::Any;
use std::sync::mpsc::{self, Receiver};
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::DeadLetter;
use fraktor_actor_kernel::kernel::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::dispatch::{BoundedQueue, MessageQueue};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;

const SYSTEM_NAME: &str = "BoundedQueueSpec";

// Sending to an unresolved path creates an envelope on the boundary. Posting
// it back lets the dead-letter subscriber read its message.
struct EnvelopeProbe {
  system: ActorSystem,
  boundary: Arc<ChannelBoundary>,
  recipient: ActorRef,
  messages: Receiver<&'static str>,
}

impl EnvelopeProbe {
  fn new() -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let mut system = ActorSystem::new(SYSTEM_NAME, boundary.clone());
    let path = ActorPath::from_string(&format!("pekko://{SYSTEM_NAME}/user/missing")).expect("a local path");
    let recipient = system.resolve_actor_ref(&path);
    let (observed, messages) = mpsc::channel();
    let subscriber = system.function_ref("envelope-probe", move |_: &ActorRef, message: Message| {
      let letter = message.downcast_ref::<DeadLetter>().expect("a dead letter");
      let payload = letter.message().downcast_ref::<&'static str>().expect("a string payload");
      observed.send(*payload).expect("the probe is listening");
    });
    system.event_stream().subscribe(Some(subscriber), EventClass::of::<DeadLetter>()).expect("subscribe");
    system.run_until_idle();
    Self { system, boundary, recipient, messages }
  }

  fn envelope(&self, payload: impl Any + Send + Sync) -> Envelope {
    self.recipient.tell(payload, self.system.dead_letters());
    self.boundary.poll().expect("tell posted the envelope")
  }

  fn payload(&mut self, envelope: Envelope) -> &'static str {
    self.boundary.post(envelope);
    self.system.run_until_idle();
    self.messages.try_recv().expect("the undeliverable envelope reached the subscriber")
  }
}

// offer must: not block if the queue is full
#[test]
fn offer_rejects_the_message_when_full() {
  let mut probe = EnvelopeProbe::new();
  let queue = BoundedQueue::new(1, &SpinLockFactory);
  assert!(queue.enqueue(probe.envelope("Hello")).is_ok());
  let rejected = queue.enqueue(probe.envelope("World")).expect_err("the queue is full");
  assert_eq!(queue.number_of_messages(), 1);
  assert_eq!(probe.payload(queue.dequeue().expect("the accepted message")), "Hello");
  assert!(queue.dequeue().is_none());

  assert!(queue.enqueue(rejected).is_ok());
  assert_eq!(probe.payload(queue.dequeue().expect("the retried message")), "World");
}

// offer must: call the backing queue if not full
#[test]
fn offer_accepts_messages_up_to_capacity() {
  let mut probe = EnvelopeProbe::new();
  let queue = BoundedQueue::new(2, &SpinLockFactory);
  assert!(queue.enqueue(probe.envelope("Hello")).is_ok());
  assert!(queue.enqueue(probe.envelope("World")).is_ok());
  assert_eq!(queue.number_of_messages(), 2);
  assert_eq!(probe.payload(queue.dequeue().expect("the first accepted message")), "Hello");
  assert_eq!(probe.payload(queue.dequeue().expect("the second accepted message")), "World");
}

// poll must: return null when the queue is empty
#[test]
fn poll_returns_none_when_empty() {
  let queue = BoundedQueue::new(1, &SpinLockFactory);
  assert!(queue.dequeue().is_none());
}

// poll must: return the first element inserted
#[test]
fn poll_returns_the_first_message_inserted() {
  let mut probe = EnvelopeProbe::new();
  let queue = BoundedQueue::new(2, &SpinLockFactory);
  assert!(queue.enqueue(probe.envelope("Hello")).is_ok());
  assert!(queue.enqueue(probe.envelope("World")).is_ok());
  assert_eq!(probe.payload(queue.dequeue().expect("the head of the queue")), "Hello");
  assert_eq!(probe.payload(queue.dequeue().expect("the remaining message")), "World");
  assert!(queue.dequeue().is_none());
}

// clear must: remove all elements from the backing queue
#[test]
fn clear_discards_all_queued_messages() {
  let probe = EnvelopeProbe::new();
  let queue = BoundedQueue::new(2, &SpinLockFactory);
  let message = Arc::new("Hello");
  let queued_message = Arc::downgrade(&message);
  assert!(queue.enqueue(probe.envelope(message)).is_ok());
  assert!(queued_message.upgrade().is_some(), "the queued envelope holds the message");

  drop(queue.drain());

  assert_eq!(queue.number_of_messages(), 0);
  assert!(queued_message.upgrade().is_none(), "clearing the queue releases the message");
}

// drainTo must: remove all elements from the queue
#[test]
fn drain_removes_all_messages_and_restores_capacity() {
  let probe = EnvelopeProbe::new();
  let queue = BoundedQueue::new(2, &SpinLockFactory);
  assert!(queue.enqueue(probe.envelope("Hello")).is_ok());
  assert!(queue.enqueue(probe.envelope("World")).is_ok());

  drop(queue.drain());
  assert_eq!(queue.number_of_messages(), 0);
  assert!(queue.dequeue().is_none());
  assert!(queue.enqueue(probe.envelope("Hello")).is_ok());
  assert!(queue.enqueue(probe.envelope("World")).is_ok());
}

// drainTo must: add all elements to the target collection
#[test]
fn drain_returns_all_messages_in_fifo_order() {
  let mut probe = EnvelopeProbe::new();
  let queue = BoundedQueue::new(2, &SpinLockFactory);
  assert!(queue.enqueue(probe.envelope("Hello")).is_ok());
  assert!(queue.enqueue(probe.envelope("World")).is_ok());

  let messages: Vec<_> = queue.drain().into_iter().map(|envelope| probe.payload(envelope)).collect();
  assert_eq!(messages, ["Hello", "World"]);
}
