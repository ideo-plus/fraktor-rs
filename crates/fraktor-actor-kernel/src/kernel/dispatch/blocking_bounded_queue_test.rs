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

//! The wait of a sender on a full [`BlockingBoundedQueue`], on the test host's
//! clock and signals, with the sender on a thread of its own.

use std::thread;
use std::time::{Duration, Instant};

use super::BlockingBoundedQueue;
use crate::kernel::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor_ref::next_actor_ref;
use crate::kernel::address::Address;
use crate::kernel::dispatch::MessageQueue;
use crate::kernel::executor::NoOpBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory};

const LONG: Duration = Duration::from_secs(30);
const SETTLE: Duration = Duration::from_millis(50);

fn envelope(value: u32) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "blocking-bounded-queue"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary));
  Envelope::new(actor.clone(), Message::new(value), actor)
}

fn full_queue(push_time_out: Duration) -> Arc<BlockingBoundedQueue> {
  let queue = Arc::new(BlockingBoundedQueue::new(1, push_time_out, &SpinLockFactory));
  assert!(queue.enqueue(envelope(1)).is_ok(), "the first envelope fits");
  queue
}

// Waits on `queue` on a thread of its own, as the mailbox does: again after
// each wake-up while the queue is full, until there is room or the time is up.
fn wait_in_thread(queue: &Arc<BlockingBoundedQueue>) -> thread::JoinHandle<(bool, Duration)> {
  let queue = Arc::clone(queue);
  thread::spawn(move || {
    let started = Instant::now();
    let mut spent = Duration::ZERO;
    let room = loop {
      if !queue.wait_for_room(&mut spent) {
        break false;
      }
      if queue.number_of_messages() < 1 {
        break true;
      }
    };
    (room, started.elapsed())
  })
}

#[test]
fn a_full_queue_refuses_an_envelope_without_waiting() {
  let queue = full_queue(LONG);
  assert!(queue.enqueue(envelope(2)).is_err());
  assert_eq!(queue.number_of_messages(), 1);
}

#[test]
fn a_waiting_sender_wakes_when_a_dequeue_makes_room() {
  let queue = full_queue(LONG);
  let waiter = wait_in_thread(&queue);
  thread::sleep(SETTLE);
  assert!(queue.dequeue().is_some());
  let (room, took) = waiter.join().expect("the waiter returns");
  assert!(room, "the waiter found room");
  assert!(took < LONG / 2, "the dequeue woke the waiter, it took {took:?}");
}

#[test]
fn a_waiting_sender_wakes_when_the_queue_is_drained() {
  let queue = full_queue(LONG);
  let waiter = wait_in_thread(&queue);
  thread::sleep(SETTLE);
  assert_eq!(queue.drain().len(), 1);
  let (room, took) = waiter.join().expect("the waiter returns");
  assert!(room);
  assert!(took < LONG / 2, "the drain woke the waiter, it took {took:?}");
}

#[test]
fn a_waiting_sender_gives_up_once_its_push_time_out_has_passed() {
  let push_time_out = Duration::from_millis(100);
  let queue = full_queue(push_time_out);
  let (room, took) = wait_in_thread(&queue).join().expect("the waiter returns");
  assert!(!room, "the queue stayed full");
  assert!(took >= push_time_out, "the waiter waited out its push time-out, it took {took:?}");
}

#[test]
fn a_sender_whose_time_is_up_still_takes_room_it_finds() {
  let queue = full_queue(Duration::from_millis(10));
  assert!(queue.dequeue().is_some());
  let mut spent = Duration::from_secs(1);
  assert!(queue.wait_for_room(&mut spent), "room comes before the time-out");
}

#[test]
fn a_push_time_out_of_zero_never_waits() {
  let queue = full_queue(Duration::ZERO);
  let mut spent = Duration::ZERO;
  let started = Instant::now();
  assert!(!queue.wait_for_room(&mut spent));
  assert!(started.elapsed() < LONG / 2);
}
