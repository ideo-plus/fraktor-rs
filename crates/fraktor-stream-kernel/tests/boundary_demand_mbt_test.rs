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

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicBool, AtomicI64, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  boundary::{ActorOutputBoundary, BatchingActorInputBoundary, Publisher, Subscriber, Subscription},
  error::StreamError,
};
use fraktor_stream_kernel_domain::boundary::{BoundaryDemand, BoundaryDemandError};
use serde::Deserialize;

const MODEL_MAX_DEMAND: i64 = 10;
const SATURATING_HALF_PLUS_ONE: i64 = i64::MAX / 2 + 1;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceRow {
  action: String,
  in_subscribed: bool,
  in_buf_count: u32,
  in_total_requested: u64,
  in_total_received: u64,
  in_upstream_completed: bool,
  in_downstream_cancelled: bool,
  out_demand: i64,
  out_saturated: bool,
  out_delivered: u64,
  out_downstream_cancelled: bool,
  out_upstream_completed: bool,
  out_failed: bool,
}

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

fn replay_run(run_name: &str, rows: &[TraceRow]) {
  let mut input = BatchingActorInputBoundary::<i32>::try_new(4).expect("power-of-two capacity");
  let upstream_sub = Arc::new(RecordingSubscription::default());
  let out = ActorOutputBoundary::<i32>::new();
  let sub = Arc::new(CollectingSubscriber::default());
  out.subscribe(sub.clone());

  let mut next_elem = 1_i32;
  let mut next_expected_dequeue = 1_i32;

  for (idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" | "idle" => {},
      | "inReceiveSubscribe" => {
        input.receive_subscribe(upstream_sub.clone());
      },
      | "inReceiveNext" => {
        input.receive_next(next_elem).expect("within requested budget");
        next_elem += 1;
      },
      | "inDequeueToStage" => {
        assert_eq!(
          input.dequeue(),
          Some(next_expected_dequeue),
          "{run_name} step {idx}: expected FIFO element {next_expected_dequeue}"
        );
        next_expected_dequeue += 1;
      },
      | "inCompleteUpstream" => {
        input.receive_complete();
      },
      | "inCancelDownstream" => {
        input.cancel();
      },
      | "outRequestPositive(1)" => {
        sub.subscription().request(1);
      },
      | "outRequestPositive(6)" => {
        sub.subscription().request(SATURATING_HALF_PLUS_ONE);
      },
      | "outRequestNonPositive" => {
        sub.subscription().request(0);
      },
      | "outDeliverNext" => {
        out.offer_upstream(42);
      },
      | "outCompleteUpstream" => {
        out.complete_upstream();
      },
      | "outCancelDownstream" => {
        sub.subscription().cancel();
      },
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }

    assert_eq!(input.is_subscribed(), row.in_subscribed, "{run_name} step {idx} ({}) inSubscribed", row.action);
    assert_eq!(input.budget().buffered, row.in_buf_count, "{run_name} step {idx} ({}) inBufCount", row.action);
    assert_eq!(
      input.total_requested(),
      row.in_total_requested,
      "{run_name} step {idx} ({}) inTotalRequested",
      row.action
    );
    assert_eq!(
      u64::try_from(upstream_sub.requested.load(Ordering::SeqCst)).expect("non-negative"),
      row.in_total_requested,
      "{run_name} step {idx} ({}) upstream requested",
      row.action
    );
    assert_eq!(input.total_received(), row.in_total_received, "{run_name} step {idx} ({}) inTotalReceived", row.action);
    assert_eq!(
      input.budget().upstream_completed,
      row.in_upstream_completed,
      "{run_name} step {idx} ({}) inUpstreamCompleted",
      row.action
    );
    assert_eq!(
      input.is_downstream_cancelled(),
      row.in_downstream_cancelled,
      "{run_name} step {idx} ({}) inDownstreamCancelled",
      row.action
    );

    let expected_demand = if row.out_saturated {
      i64::MAX - (MODEL_MAX_DEMAND - row.out_demand)
    } else if row.out_demand == 6 {
      SATURATING_HALF_PLUS_ONE
    } else {
      row.out_demand
    };
    assert_eq!(out.remaining_demand(), expected_demand, "{run_name} step {idx} ({}) outDemand", row.action);
    assert_eq!(out.delivered_count(), row.out_delivered, "{run_name} step {idx} ({}) outDelivered", row.action);
    assert_eq!(
      out.is_downstream_cancelled(),
      row.out_downstream_cancelled,
      "{run_name} step {idx} ({}) outDownstreamCancelled",
      row.action
    );
    assert_eq!(
      out.is_upstream_completed(),
      row.out_upstream_completed,
      "{run_name} step {idx} ({}) outUpstreamCompleted",
      row.action
    );
    assert_eq!(
      sub.completed.load(Ordering::SeqCst),
      row.out_upstream_completed && !row.out_failed,
      "{run_name} step {idx} ({}) subscriber on_complete delivered",
      row.action
    );
    assert_eq!(out.is_failed(), row.out_failed, "{run_name} step {idx} ({}) outFailed", row.action);
    assert_eq!(
      !sub.errors.lock().unwrap().is_empty(),
      row.out_failed,
      "{run_name} step {idx} ({}) subscriber on_error delivered",
      row.action
    );
  }
}

#[test]
fn boundary_demand_runs_replay() {
  let traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("boundary_demand_traces.json")).expect("decode boundary_demand_traces.json");
  assert!(!traces.is_empty());
  for (run_name, rows) in &traces {
    replay_run(run_name, rows);
  }
}

#[test]
fn boundary_demand_rejects_broken_modes() {
  // Mutant fixture negative control: replay harness must reject a mutant trace that fails to
  // decrement demand on delivery.
  let mutant_traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("boundary_demand_keep_demand_traces.json"))
      .expect("decode boundary_demand_keep_demand_traces.json");
  assert!(!mutant_traces.is_empty());
  for (run_name, rows) in &mutant_traces {
    assert!(
      std::panic::catch_unwind(|| replay_run(run_name, rows)).is_err(),
      "{run_name}: replay harness must reject keep_demand mutant trace"
    );
  }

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
