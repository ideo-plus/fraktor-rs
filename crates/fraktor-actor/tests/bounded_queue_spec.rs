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
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::DeadLetter;
use fraktor_actor_kernel::kernel::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::dispatch::{BlockingBoundedQueue, BoundedQueue, MessageQueue};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;

const SYSTEM_NAME: &str = "BoundedQueueSpec";
// A push time-out no test waits out, standing in for the unbounded wait of
// `put` and for `offer` with a time-out of 1000 days.
const LONG: Duration = Duration::from_secs(30);
// How long a sender is given to start waiting before the test looks at it.
const SETTLE: Duration = Duration::from_millis(50);
// A sender that a dequeue wakes returns well within this. A sender that
// nobody wakes sleeps out one slice of its wait, which is 1 second
// (`LONGEST_SLEEP` of `BlockingBoundedQueue`), and comes back after it.
const WOKEN: Duration = Duration::from_millis(900);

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

// Offers `envelope` as a mailbox with a push time-out does: again after each
// wait for room, until it fits or the push time-out is used up.
fn offer_waiting(queue: &BlockingBoundedQueue, mut envelope: Envelope) -> Result<(), Envelope> {
  let mut spent = Duration::ZERO;
  loop {
    match queue.enqueue(envelope) {
      | Ok(()) => return Ok(()),
      | Err(refused) if queue.wait_for_room(&mut spent) => envelope = refused,
      | Err(refused) => return Err(refused),
    }
  }
}

type Sender = JoinHandle<(Result<(), Envelope>, Duration)>;

// Runs `offer_waiting` on a thread of its own and returns once the thread
// has started, as the original's `latch` does.
fn offer_in_thread(queue: &Arc<BlockingBoundedQueue>, envelope: Envelope) -> Sender {
  let queue = Arc::clone(queue);
  let (started, has_started) = mpsc::channel();
  let sender = thread::spawn(move || {
    started.send(()).expect("the test is listening");
    let begun = Instant::now();
    let offered = offer_waiting(&queue, envelope);
    (offered, begun.elapsed())
  });
  has_started.recv().expect("the sender started");
  thread::sleep(SETTLE);
  sender
}

fn blocking_queue(
  probe: &EnvelopeProbe,
  capacity: usize,
  push_time_out: Duration,
  held: &[&'static str],
) -> Arc<BlockingBoundedQueue> {
  let queue = Arc::new(BlockingBoundedQueue::new(capacity, push_time_out, &SpinLockFactory));
  for payload in held {
    assert!(queue.enqueue(probe.envelope(*payload)).is_ok(), "{payload} fits");
  }
  queue
}

// Constructor must: accept an empty backing Queue
#[test]
fn constructor_creates_an_empty_queue() {
  let queue = BoundedQueue::new(10, &SpinLockFactory);
  assert_eq!(queue.number_of_messages(), 0);
  assert!(!queue.has_messages());
}

// put must: call the backing queue if not full
#[test]
fn put_queues_the_messages_in_order_when_not_full() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 2, LONG, &[]);
  let started = Instant::now();
  assert!(offer_waiting(&queue, probe.envelope("Hello")).is_ok());
  assert!(offer_waiting(&queue, probe.envelope("World")).is_ok());
  assert!(started.elapsed() < LONG / 2, "a queue with room does not wait");
  assert_eq!(probe.payload(queue.dequeue().expect("the first message")), "Hello");
  assert_eq!(probe.payload(queue.dequeue().expect("the second message")), "World");
}

// put must: block when the queue is full
#[test]
fn put_blocks_when_the_queue_is_full() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &["1"]);
  let sender = offer_in_thread(&queue, probe.envelope("2"));

  assert!(!sender.is_finished(), "the sender waits for room");
  assert_eq!(queue.number_of_messages(), 1);
  assert_eq!(probe.payload(queue.dequeue().expect("the first message")), "1");
  assert!(sender.join().expect("the sender returns").0.is_ok());
}

// put must: block until the backing queue has space
#[test]
fn put_blocks_until_the_queue_has_room() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &["a"]);
  let sender = offer_in_thread(&queue, probe.envelope("b"));
  assert!(!sender.is_finished(), "the sender waits for room");

  assert_eq!(probe.payload(queue.dequeue().expect("the queued message")), "a");
  let (offered, took) = sender.join().expect("the sender returns");
  assert!(offered.is_ok(), "the sender found room");
  assert!(took < WOKEN, "the dequeue woke the sender, it took {took:?}");
  assert_eq!(probe.payload(queue.dequeue().expect("the waiting message")), "b");
}

// put must: check the backing queue size before offering
#[test]
fn put_checks_the_queue_size_again_after_a_wake_up() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &["a"]);
  let sender = offer_in_thread(&queue, probe.envelope("b"));

  queue.wake_waiting_senders();
  thread::sleep(SETTLE);
  assert!(!sender.is_finished(), "the queue is still full, so the sender waits again");
  assert_eq!(queue.number_of_messages(), 1);

  assert_eq!(probe.payload(queue.dequeue().expect("the queued message")), "a");
  assert!(sender.join().expect("the sender returns").0.is_ok());
  assert_eq!(probe.payload(queue.dequeue().expect("the waiting message")), "b");
}

// take must: call the backing queue if not empty
#[test]
fn take_returns_the_queued_message_when_not_empty() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &["Hello"]);
  assert_eq!(probe.payload(queue.dequeue().expect("the queued message")), "Hello");
  assert!(queue.dequeue().is_none());
}

// take must: signal notFull when taking an element
#[test]
fn take_wakes_a_sender_waiting_for_room() {
  let probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &["Hello"]);
  let sender = offer_in_thread(&queue, probe.envelope("World"));

  assert!(queue.dequeue().is_some());
  let (offered, took) = sender.join().expect("the sender returns");
  assert!(offered.is_ok());
  assert!(took < WOKEN, "the dequeue woke the sender, it took {took:?}");
}

// offer with timeout must: not block if the queue is not full
#[test]
fn offer_with_timeout_does_not_wait_when_not_full() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &[]);
  let started = Instant::now();
  assert!(offer_waiting(&queue, probe.envelope("Hello")).is_ok());
  assert!(started.elapsed() < LONG / 2, "a queue with room does not wait");
  assert_eq!(probe.payload(queue.dequeue().expect("the offered message")), "Hello");
}

// offer with timeout must: block for at least the timeout if the queue is full
#[test]
fn offer_with_timeout_waits_at_least_the_timeout_when_full() {
  let mut probe = EnvelopeProbe::new();
  let push_time_out = Duration::from_millis(200);
  let queue = blocking_queue(&probe, 1, push_time_out, &["Hello"]);
  let started = Instant::now();
  assert!(offer_waiting(&queue, probe.envelope("World")).is_err());
  let took = started.elapsed();
  assert!(took >= push_time_out, "the sender waited out its time-out, it took {took:?}");
  assert_eq!(queue.number_of_messages(), 1);
  assert_eq!(probe.payload(queue.dequeue().expect("the queued message")), "Hello");
}

// offer with timeout must: return false if the timeout is exceeded
#[test]
fn offer_with_timeout_refuses_the_message_once_the_timeout_is_exceeded() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, Duration::from_millis(100), &["Hello"]);
  let refused = offer_waiting(&queue, probe.envelope("World")).expect_err("the queue stayed full");
  assert_eq!(probe.payload(refused), "World");
  assert_eq!(probe.payload(queue.dequeue().expect("the queued message")), "Hello");
  assert!(queue.dequeue().is_none(), "the refused message was not queued");
}

// offer with timeout must: block for less than the timeout when the queue becomes not full
#[test]
fn offer_with_timeout_returns_early_when_the_queue_gets_room() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &["Hello"]);
  let sender = offer_in_thread(&queue, probe.envelope("World"));
  assert!(!sender.is_finished(), "the sender waits for room");

  assert!(queue.dequeue().is_some());
  let (offered, took) = sender.join().expect("the sender returns");
  assert!(offered.is_ok(), "the sender found room before its time-out");
  assert!(took < WOKEN, "the dequeue woke the sender, it took {took:?}");
  assert_eq!(probe.payload(queue.dequeue().expect("the waiting message")), "World");
}

// offer with timeout must: check the backing queue size before offering
#[test]
fn offer_with_timeout_checks_the_queue_size_again_after_a_wake_up() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &["Hello"]);
  let sender = offer_in_thread(&queue, probe.envelope("World"));

  queue.wake_waiting_senders();
  thread::sleep(SETTLE);
  assert!(!sender.is_finished(), "the queue is still full, so the sender waits again");
  assert_eq!(queue.number_of_messages(), 1);

  assert_eq!(probe.payload(queue.dequeue().expect("the queued message")), "Hello");
  assert!(sender.join().expect("the sender returns").0.is_ok());
  assert_eq!(probe.payload(queue.dequeue().expect("the waiting message")), "World");
}

// put must: reject null elements
//
// The original's null is the empty marker `poll` returns. Here the empty
// marker is `None` from `dequeue`, and `put` takes an `Envelope`, which cannot
// be `None`: the queue never mistakes the empty marker for an element.
#[test]
fn put_never_takes_the_empty_marker_for_an_element() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &[]);
  assert!(queue.dequeue().is_none(), "an empty queue answers None");
  assert!(offer_waiting(&queue, probe.envelope("Hello")).is_ok());
  assert_eq!(queue.number_of_messages(), 1);
  assert_eq!(probe.payload(queue.dequeue().expect("the element, not the empty marker")), "Hello");
  assert!(queue.dequeue().is_none(), "the queue is empty again");
  assert_eq!(queue.number_of_messages(), 0);
}

// offer must: reject null elements
#[test]
fn offer_never_takes_the_empty_marker_for_an_element() {
  let mut probe = EnvelopeProbe::new();
  let queue = BoundedQueue::new(1, &SpinLockFactory);
  assert!(queue.dequeue().is_none(), "an empty queue answers None");
  assert!(queue.enqueue(probe.envelope("Hello")).is_ok());
  assert!(queue.has_messages());
  assert_eq!(probe.payload(queue.dequeue().expect("the element, not the empty marker")), "Hello");
  assert!(queue.dequeue().is_none(), "the queue is empty again");
  assert!(!queue.has_messages());
}
