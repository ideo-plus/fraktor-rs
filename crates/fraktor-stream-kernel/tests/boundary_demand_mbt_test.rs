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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/boundary_demand.qnt`
//! against `BatchingActorInputBoundary`, `ActorOutputBoundary`, and `BoundaryDemand` (#1884).

use std::sync::{
  atomic::{AtomicBool, AtomicI64, Ordering},
  Arc, Mutex,
};

use fraktor_stream_kernel::kernel::{
  boundary::{ActorOutputBoundary, BatchingActorInputBoundary, Publisher, Subscriber, Subscription},
  error::StreamError,
};
use fraktor_stream_kernel_domain::boundary::{BoundaryDemand, BoundaryDemandError};

#[derive(Default)]
struct RecordingSubscription {
  requested: AtomicI64,
  cancelled: AtomicBool,
}

impl Subscription for RecordingSubscription {
  fn request(&self, n: i64) {
    self.requested.fetch_add(n, Ordering::SeqCst);
  }

  fn cancel(&self) {
    self.cancelled.store(true, Ordering::SeqCst);
  }
}

#[derive(Default)]
struct CollectingSubscriber {
  subscription: Mutex<Option<Arc<dyn Subscription>>>,
  elements: Mutex<Vec<i32>>,
  completed: AtomicBool,
  errors: Mutex<Vec<StreamError>>,
}

impl Subscriber<i32> for CollectingSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
    *self.subscription.lock().unwrap() = Some(subscription);
  }

  fn on_next(&self, element: i32) {
    self.elements.lock().unwrap().push(element);
  }

  fn on_error(&self, error: StreamError) {
    self.errors.lock().unwrap().push(error);
  }

  fn on_complete(&self) {
    self.completed.store(true, Ordering::SeqCst);
  }
}

impl CollectingSubscriber {
  fn subscription(&self) -> Arc<dyn Subscription> {
    self.subscription.lock().unwrap().clone().expect("subscription received")
  }
}

#[test]
fn boundary_demand_runs_replay() {
  // Witness 1: singleSourceRequestOneDeliverAndCompleteTest (SCN-SBD-001)
  let out1 = ActorOutputBoundary::<i32>::new();
  let sub1 = Arc::new(CollectingSubscriber::default());
  out1.subscribe(sub1.clone());
  out1.offer_upstream(42);
  out1.complete_upstream();
  assert!(sub1.elements.lock().unwrap().is_empty(), "must not deliver before request(1)");
  sub1.subscription().request(1);
  assert_eq!(*sub1.elements.lock().unwrap(), vec![42]);
  assert!(sub1.completed.load(Ordering::SeqCst));
  assert_eq!(out1.remaining_demand(), 0);

  // Witness 2: inputBoundaryPrefetchAndBatchReplenishTest (SCN-SBD-002)
  let mut input = BatchingActorInputBoundary::<i32>::try_new(4).expect("power-of-two capacity");
  let upstream_sub = Arc::new(RecordingSubscription::default());
  input.receive_subscribe(upstream_sub.clone());
  assert_eq!(input.total_requested(), 4);
  assert_eq!(upstream_sub.requested.load(Ordering::SeqCst), 4);
  assert_eq!(input.budget().buffered, 0);
  for elem in 1..=4 {
    input.receive_next(elem).expect("within requested budget");
    assert_eq!(input.budget().buffered, u32::try_from(elem).expect("positive element index"));
  }
  assert_eq!(input.budget().buffered, 4);
  assert_eq!(input.total_received(), 4);
  assert_eq!(input.dequeue(), Some(1));
  assert_eq!(input.total_requested(), 4, "first dequeue does not replenish yet (batch_size = 2)");
  assert_eq!(input.dequeue(), Some(2));
  assert_eq!(input.total_requested(), 6, "second dequeue replenishes batch_size = 2");
  assert_eq!(upstream_sub.requested.load(Ordering::SeqCst), 6);
  input.receive_complete();
  assert_eq!(input.dequeue(), Some(3));
  assert_eq!(input.dequeue(), Some(4));
  assert_eq!(input.total_requested(), 6, "no further replenish after upstream complete");

  // Witness 3: outputDemandSaturatesAndDecrementsOnDeliveryTest (SCN-SBD-003)
  let out3 = ActorOutputBoundary::<i32>::new();
  let sub3 = Arc::new(CollectingSubscriber::default());
  out3.subscribe(sub3.clone());
  sub3.subscription().request(i64::MAX);
  sub3.subscription().request(10);
  assert_eq!(out3.remaining_demand(), i64::MAX);
  out3.offer_upstream(7);
  assert_eq!(*sub3.elements.lock().unwrap(), vec![7]);
  assert_eq!(out3.remaining_demand(), i64::MAX - 1);
  sub3.subscription().cancel();
  assert!(out3.is_downstream_cancelled());
  out3.offer_upstream(8);
  assert_eq!(*sub3.elements.lock().unwrap(), vec![7], "no delivery after cancel");

  // Witness 4: nonPositiveRequestCancelsAndFailsTest (SCN-SBD-004)
  let out4 = ActorOutputBoundary::<i32>::new();
  let sub4 = Arc::new(CollectingSubscriber::default());
  out4.subscribe(sub4.clone());
  sub4.subscription().request(0);
  assert!(out4.is_downstream_cancelled());
  assert_eq!(sub4.errors.lock().unwrap().len(), 1);
}

#[test]
fn boundary_demand_rejects_broken_modes() {
  // Negative control 1 (bugInputBufferOverrunTest): invalid capacity rejected & 5th element fails.
  assert!(BatchingActorInputBoundary::<i32>::try_new(0).is_err());
  assert!(BatchingActorInputBoundary::<i32>::try_new(3).is_err());
  let mut input = BatchingActorInputBoundary::<i32>::try_new(4).expect("power-of-two capacity");
  let upstream_sub = Arc::new(RecordingSubscription::default());
  input.receive_subscribe(upstream_sub.clone());
  for elem in 0..4 {
    input.receive_next(elem).expect("fits in capacity 4");
  }
  assert!(input.receive_next(99).is_err(), "buffer overrun must be rejected");
  input.receive_complete();
  input.cancel();
  assert!(!upstream_sub.cancelled.load(Ordering::SeqCst), "must not cancel already-completed upstream");

  // Negative control 2 (bugDeliverWithoutDemandTest): enqueued element is not delivered with 0
  // demand.
  let out = ActorOutputBoundary::<i32>::new();
  let sub = Arc::new(CollectingSubscriber::default());
  out.subscribe(sub.clone());
  out.offer_upstream(1);
  assert!(sub.elements.lock().unwrap().is_empty());
  assert_eq!(out.delivered_count(), 0);

  // Leak check: dropping both boundary and subscriber without request/cancel frees both cleanly.
  let leak_out = ActorOutputBoundary::<i32>::new();
  let leak_sub = Arc::new(CollectingSubscriber::default());
  leak_out.subscribe(leak_sub.clone());
  leak_out.offer_upstream(77);
  let weak_out = Arc::downgrade(&leak_out);
  let weak_sub = Arc::downgrade(&leak_sub);
  drop(leak_out);
  drop(leak_sub);
  assert!(weak_out.upgrade().is_none(), "ActorOutputBoundary must not retain Arc cycle");
  assert!(weak_sub.upgrade().is_none(), "Subscriber must not retain Arc cycle");

  // Negative control 3 (bugDemandOverflowWrapsNegativeTest): saturation never wraps negative.
  let d = BoundaryDemand::zero().add_saturating(i64::MAX).expect("valid").add_saturating(1).expect("saturates");
  assert_eq!(d.remaining(), i64::MAX);
  assert_eq!(BoundaryDemand::zero().add_saturating(-5), Err(BoundaryDemandError::NonPositiveRequest));

  // Negative control 4 (bugNonPositiveRequestLeavesOpenTest): negative request cancels and signals
  // onError.
  sub.subscription().request(-1);
  assert!(out.is_downstream_cancelled());
  assert_eq!(sub.errors.lock().unwrap().len(), 1);
}
