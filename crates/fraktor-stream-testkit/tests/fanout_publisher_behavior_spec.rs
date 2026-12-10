// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../impl/FanoutPublisherBehaviorSpec.scala` (#1888).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  attributes::SubscriptionTimeoutMode,
  boundary::{FanoutPublisherBridge, Publisher},
  error::{StreamError, SubscriptionTimeoutError},
};
use fraktor_stream_testkit::testkit::{SubscriberEvent, TestSubscriber};

#[test]
fn delivers_elements_to_multiple_subscribers_and_continues_on_partial_cancel() {
  let bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  let s1 = TestSubscriber::probe();
  let s2 = TestSubscriber::probe();
  bridge.subscribe(s1.clone());
  bridge.subscribe(s2.clone());
  s1.expect_subscription();
  s2.expect_subscription();

  assert!(bridge.push_upstream(1));
  assert!(bridge.push_upstream(2));
  s1.request(1);
  s1.expect_next(1);
  s1.cancel();
  assert!(!bridge.is_stage_completed());

  s2.request(2);
  s2.expect_next(1);
  s2.expect_next(2);
  bridge.complete_upstream();
  s2.expect_complete();
  assert!(bridge.is_stage_completed());
}

#[test]
fn late_subscriber_receives_completion_or_failure_after_upstream_terminates() {
  let completed_bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  completed_bridge.complete_upstream();
  let late_ok = TestSubscriber::probe();
  completed_bridge.subscribe(late_ok.clone());
  late_ok.expect_subscription();
  late_ok.expect_complete();

  let failed_bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  failed_bridge.fail_upstream(StreamError::from_message("fanout-boom"));
  let late_err = TestSubscriber::probe();
  failed_bridge.subscribe(late_err.clone());
  late_err.expect_subscription();
  assert!(matches!(late_err.expect_event(), SubscriberEvent::OnError(_)));
}

#[test]
fn subscription_timeout_cancel_fails_stage_while_warn_keeps_accepting_subscribers() {
  let cancel_bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  cancel_bridge.on_subscription_timeout();
  assert!(cancel_bridge.is_stage_failed());
  let late = TestSubscriber::probe();
  cancel_bridge.subscribe(late.clone());
  late.expect_subscription();
  match late.expect_event() {
    | SubscriberEvent::OnError(err) => assert!(err.downcast_ref::<SubscriptionTimeoutError>().is_some()),
    | _ => panic!("expected SubscriptionTimeoutError"),
  }

  let warn_bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Warn).unwrap();
  warn_bridge.on_subscription_timeout();
  assert_eq!(warn_bridge.warn_count(), 1);
  assert!(!warn_bridge.is_stage_failed());
  let s = TestSubscriber::probe();
  warn_bridge.subscribe(s.clone());
  s.expect_subscription();
  assert!(warn_bridge.push_upstream(7));
  s.request(1);
  s.expect_next(7);
}
