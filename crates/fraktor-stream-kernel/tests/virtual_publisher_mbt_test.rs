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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/virtual_publisher.qnt`
//! against `VirtualPublisher` and `ActorOutputBoundary` (#1884).

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_stream_kernel::kernel::{
  attributes::SubscriptionTimeoutMode,
  boundary::{ActorOutputBoundary, Publisher, Subscriber, Subscription, VirtualPublisher},
  error::StreamError,
};

#[derive(Default)]
struct RecordingSubscriber {
  on_subscribe_count: AtomicUsize,
  on_error_count: AtomicUsize,
  elements: Mutex<Vec<i32>>,
}

impl Subscriber<i32> for RecordingSubscriber {
  fn on_subscribe(&self, _subscription: Arc<dyn Subscription>) {
    self.on_subscribe_count.fetch_add(1, Ordering::SeqCst);
  }

  fn on_next(&self, element: i32) {
    self.elements.lock().unwrap().push(element);
  }

  fn on_error(&self, _error: StreamError) {
    self.on_error_count.fetch_add(1, Ordering::SeqCst);
  }

  fn on_complete(&self) {}
}

#[test]
fn virtual_publisher_runs_replay() {
  // Witness 1: subscribeBeforeRegisterAttachesOnceTest (SCN-SVP-001)
  let vp1 = Arc::new(VirtualPublisher::<i32>::new());
  let s1 = Arc::new(RecordingSubscriber::default());
  let s2 = Arc::new(RecordingSubscriber::default());
  let witness1_steps = [
    ("initial", "Empty", 0, 0),
    ("subscribe_first", "HasSubscriber", 0, 0),
    ("register_publisher", "Inert", 1, 0),
    ("subscribe_second", "Inert", 1, 1),
  ];
  for (step, expected_state, expected_real, expected_rejected) in witness1_steps {
    match step {
      | "initial" => {},
      | "subscribe_first" => vp1.subscribe(s1.clone()),
      | "register_publisher" => vp1.register_publisher(ActorOutputBoundary::<i32>::new()),
      | "subscribe_second" => vp1.subscribe(s2.clone()),
      | other => panic!("unexpected step: {other}"),
    }
    assert_eq!(vp1.state_name(), expected_state);
    assert_eq!(vp1.real_subscriber_count(), expected_real);
    assert_eq!(vp1.rejected_subscribers(), expected_rejected);
  }
  assert_eq!(s1.on_subscribe_count.load(Ordering::SeqCst), 1);
  assert_eq!(s2.on_error_count.load(Ordering::SeqCst), 1);

  // Witness 2: registerBeforeSubscribeAttachesOnceTest (SCN-SVP-002)
  let vp2 = Arc::new(VirtualPublisher::<i32>::new());
  let pub2 = ActorOutputBoundary::<i32>::new();
  vp2.register_publisher(pub2);
  assert_eq!(vp2.state_name(), "HasPublisher");
  let s3 = Arc::new(RecordingSubscriber::default());
  vp2.subscribe(s3.clone());
  assert_eq!(vp2.state_name(), "Inert");
  assert_eq!(vp2.real_subscriber_count(), 1);
  assert_eq!(s3.on_subscribe_count.load(Ordering::SeqCst), 1);

  let s4 = Arc::new(RecordingSubscriber::default());
  vp2.subscribe(s4.clone());
  assert_eq!(vp2.rejected_subscribers(), 1);
  assert_eq!(s4.on_error_count.load(Ordering::SeqCst), 1);

  // Witness 3: cancelTimeoutBeforeRegisterRejectsLaterUserTest (SCN-SVP-003)
  let vp3 = Arc::new(VirtualPublisher::<i32>::new());
  vp3.on_subscription_timeout(SubscriptionTimeoutMode::Cancel);
  assert_eq!(vp3.state_name(), "HasSubscriber");
  assert!(vp3.is_cancelling_subscribed());
  let pub3 = ActorOutputBoundary::<i32>::new();
  vp3.register_publisher(pub3.clone());
  assert_eq!(vp3.state_name(), "Inert");
  assert_eq!(vp3.real_subscriber_count(), 0);
  assert!(pub3.is_downstream_cancelled());
  let s5 = Arc::new(RecordingSubscriber::default());
  vp3.subscribe(s5.clone());
  assert_eq!(vp3.rejected_subscribers(), 1);
  assert_eq!(s5.on_error_count.load(Ordering::SeqCst), 1);

  // Witness 4: cancelTimeoutAfterRegisterRejectsLaterUserTest (SCN-SVP-004)
  let vp4 = Arc::new(VirtualPublisher::<i32>::new());
  let pub4 = ActorOutputBoundary::<i32>::new();
  vp4.register_publisher(pub4.clone());
  vp4.on_subscription_timeout(SubscriptionTimeoutMode::Cancel);
  assert_eq!(vp4.state_name(), "Inert");
  assert_eq!(vp4.real_subscriber_count(), 0);
  assert!(pub4.is_downstream_cancelled());
  let s6 = Arc::new(RecordingSubscriber::default());
  vp4.subscribe(s6.clone());
  assert_eq!(vp4.rejected_subscribers(), 1);
  assert_eq!(s6.on_error_count.load(Ordering::SeqCst), 1);

  // Witness 5: warnTimeoutAllowsSubsequentSubscriptionTest (SCN-SVP-005)
  let vp5 = Arc::new(VirtualPublisher::<i32>::new());
  let pub5 = ActorOutputBoundary::<i32>::new();
  vp5.register_publisher(pub5);
  vp5.on_subscription_timeout(SubscriptionTimeoutMode::Warn);
  assert_eq!(vp5.state_name(), "HasPublisher");
  let s7 = Arc::new(RecordingSubscriber::default());
  vp5.subscribe(s7.clone());
  assert_eq!(vp5.state_name(), "Inert");
  assert_eq!(vp5.real_subscriber_count(), 1);

  // Leak check: Arc/Weak releases VirtualPublisher and ActorOutputBoundary cleanly.
  let weak_vp = Arc::downgrade(&vp1);
  drop(vp1);
  assert!(weak_vp.upgrade().is_none(), "VirtualPublisher must not retain an Arc cycle");
}

#[test]
fn virtual_publisher_rejects_broken_modes() {
  // Negative control 1 (bugAcceptSecondSubscriberTest): second subscriber is always rejected.
  let vp = Arc::new(VirtualPublisher::<i32>::new());
  vp.register_publisher(ActorOutputBoundary::<i32>::new());
  let first = Arc::new(RecordingSubscriber::default());
  let second = Arc::new(RecordingSubscriber::default());
  vp.subscribe(first);
  vp.subscribe(second.clone());
  assert_eq!(vp.real_subscriber_count(), 1);
  assert_eq!(second.on_error_count.load(Ordering::SeqCst), 1);

  // Negative control 2 (bugSubscribeAfterCancelTimeoutTest): user after Cancel timeout gets
  // onError.
  let vp2 = Arc::new(VirtualPublisher::<i32>::new());
  vp2.on_subscription_timeout(SubscriptionTimeoutMode::Cancel);
  let late = Arc::new(RecordingSubscriber::default());
  vp2.subscribe(late.clone());
  assert_eq!(vp2.real_subscriber_count(), 0);
  assert_eq!(late.on_error_count.load(Ordering::SeqCst), 1);

  // Negative control 3 (bugDeliverOnSubscribeWithoutPublisherTest): no onSubscribe before register.
  let vp3 = Arc::new(VirtualPublisher::<i32>::new());
  let waiting = Arc::new(RecordingSubscriber::default());
  vp3.subscribe(waiting.clone());
  assert_eq!(waiting.on_subscribe_count.load(Ordering::SeqCst), 0);
}
