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

//! `TestPublisher` manual and convenience probes (`StreamTestKit.scala:91-390`).

use std::{collections::VecDeque, sync::Mutex};

use fraktor_stream_kernel::kernel::{
  boundary::{Publisher, Subscriber, Subscription},
  error::StreamError,
  sync::{Arc, Weak},
};

use super::PublisherEvent;

struct TestPublisherState<T> {
  subscriber: Option<Arc<dyn Subscriber<T>>>,
  events: VecDeque<PublisherEvent>,
  pending_request: i64,
}

struct ProbeSubscription<T> {
  publisher: Weak<TestPublisher<T>>,
}

impl<T: Send + 'static> Subscription for ProbeSubscription<T> {
  fn request(&self, n: i64) {
    if let Some(pub_ref) = self.publisher.upgrade() {
      let mut guard = pub_ref.state.lock().unwrap_or_else(|e| e.into_inner());
      guard.events.push_back(PublisherEvent::RequestMore(n));
    }
  }

  fn cancel(&self) {
    if let Some(pub_ref) = self.publisher.upgrade() {
      let mut guard = pub_ref.state.lock().unwrap_or_else(|e| e.into_inner());
      guard.events.push_back(PublisherEvent::CancelSubscription);
    }
  }
}

/// Probe implementing [`Publisher`] for driving test streams (`StreamTestKit.scala`).
pub struct TestPublisher<T> {
  self_ref: Mutex<Option<Weak<Self>>>,
  state: Mutex<TestPublisherState<T>>,
}

impl<T: Send + 'static> TestPublisher<T> {
  /// Creates a manual probe (`TestPublisher.manualProbe`).
  #[must_use]
  pub fn manual_probe() -> Arc<Self> {
    let probe = Arc::new(Self {
      self_ref: Mutex::new(None),
      state: Mutex::new(TestPublisherState { subscriber: None, events: VecDeque::new(), pending_request: 0 }),
    });
    let weak = Arc::downgrade(&probe);
    *probe.self_ref.lock().unwrap_or_else(|e| e.into_inner()) = Some(weak);
    probe
  }

  /// Creates a convenience probe (`TestPublisher.probe`).
  #[must_use]
  pub fn probe() -> Arc<Self> {
    Self::manual_probe()
  }

  /// Expects a `Subscribe` event.
  pub fn expect_subscription(&self) {
    match self.expect_event() {
      | PublisherEvent::Subscribe => {},
      | other => panic!("expected Subscribe, got {other:?}"),
    }
  }

  /// Pops the next [`PublisherEvent`].
  pub fn expect_event(&self) -> PublisherEvent {
    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
    guard.events.pop_front().unwrap_or_else(|| panic!("expected PublisherEvent, but queue was empty"))
  }

  /// Expects `RequestMore(n)` and adds `n` to `pending_request`
  /// (`TestPublisherSubscriberSpec.scala:72-82`).
  pub fn expect_request(&self) -> i64 {
    let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
    if matches!(guard.events.front(), Some(PublisherEvent::Subscribe)) {
      guard.events.pop_front();
    }
    match guard.events.pop_front() {
      | Some(PublisherEvent::RequestMore(n)) => {
        guard.pending_request = guard.pending_request.saturating_add(n);
        n
      },
      | other => panic!("expected RequestMore, got {other:?}"),
    }
  }

  /// Returns current `pending_request`.
  #[must_use]
  pub fn pending_request(&self) -> i64 {
    self.state.lock().unwrap_or_else(|e| e.into_inner()).pending_request
  }

  /// Sends `element` to the attached subscriber and decrements `pending_request` when positive.
  pub fn send_next(&self, element: T) {
    let sub = {
      let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
      if guard.pending_request > 0 {
        guard.pending_request -= 1;
      }
      guard.subscriber.clone().expect("no subscriber attached to TestPublisher")
    };
    sub.on_next(element);
  }

  /// Sends `on_complete` to the attached subscriber.
  pub fn send_complete(&self) {
    let sub = {
      let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
      guard.subscriber.take().expect("no subscriber attached to TestPublisher")
    };
    sub.on_complete();
  }

  /// Sends `on_error` to the attached subscriber.
  pub fn send_error(&self, error: StreamError) {
    let sub = {
      let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
      guard.subscriber.take().expect("no subscriber attached to TestPublisher")
    };
    sub.on_error(error);
  }
}

impl<T: Send + 'static> Publisher<T> for TestPublisher<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) {
    let prev_subscriber = {
      let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
      let prev = guard.subscriber.replace(subscriber.clone());
      guard.events.push_back(PublisherEvent::Subscribe);
      prev
    };
    drop(prev_subscriber);
    let weak = self.self_ref.lock().unwrap_or_else(|e| e.into_inner()).clone();
    if let Some(publisher) = weak {
      let sub: Box<dyn Subscription> = Box::new(ProbeSubscription { publisher });
      subscriber.on_subscribe(Arc::from(sub));
    }
  }
}
