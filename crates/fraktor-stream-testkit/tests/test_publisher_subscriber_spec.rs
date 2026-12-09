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

//! Full port of Pekko v2.0.0 `TestPublisherSubscriberSpec.scala` (3 cases).

use fraktor_stream_kernel::kernel::boundary::Publisher;
use fraktor_stream_testkit::testkit::{PublisherEvent, SubscriberEvent, TestPublisher, TestSubscriber};

/// Case 1 (`TestPublisherSubscriberSpec.scala:30-55`):
/// "TestPublisher and TestSubscriber must have all events accessible from manual probes".
#[test]
fn have_all_events_accessible_from_manual_probes() {
  let upstream = TestPublisher::<i32>::manual_probe();
  let downstream = TestSubscriber::<i32>::manual_probe();
  upstream.subscribe(downstream.clone());

  let SubscriberEvent::OnSubscribe(sub) = downstream.expect_event() else {
    panic!("expected OnSubscribe");
  };
  assert_eq!(upstream.expect_event(), PublisherEvent::Subscribe);

  sub.request(2);
  assert_eq!(upstream.expect_event(), PublisherEvent::RequestMore(2));

  upstream.send_next(1);
  assert!(matches!(downstream.expect_event(), SubscriberEvent::OnNext(1)));

  upstream.send_complete();
  assert!(matches!(downstream.expect_event(), SubscriberEvent::OnComplete));
}

/// Case 2 (`TestPublisherSubscriberSpec.scala:57-70`):
/// "TestPublisher and TestSubscriber must handle gracefully partial function that is not suitable".
#[test]
#[should_panic(expected = "expected message matching partial function")]
fn handle_gracefully_partial_function_that_is_not_suitable() {
  let upstream = TestPublisher::<i32>::probe();
  let downstream = TestSubscriber::<i32>::probe();
  upstream.subscribe(downstream.clone());

  downstream.request(1);
  upstream.send_next(1);
  let _ = downstream.expect_next_pf(|&x| (x == 99).then_some(x));
}

/// Case 3 (`TestPublisherSubscriberSpec.scala:72-82`):
/// "TestPublisher and TestSubscriber must properly update pendingRequest in expectRequest".
#[test]
fn properly_update_pending_request_in_expect_request() {
  let upstream = TestPublisher::<i32>::probe();
  let downstream = TestSubscriber::<i32>::probe();
  upstream.subscribe(downstream.clone());

  downstream.request(3);
  assert_eq!(upstream.expect_request(), 3);
  assert_eq!(upstream.pending_request(), 3);

  upstream.send_next(1);
  assert_eq!(upstream.pending_request(), 2);
  downstream.expect_next(1);

  downstream.request(2);
  assert_eq!(upstream.expect_request(), 2);
  assert_eq!(upstream.pending_request(), 4);
}
