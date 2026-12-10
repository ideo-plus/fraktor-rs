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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/fanout_ring_buffer.qnt`
//! driving `BufferFactory`, `FixedSizeBuffer`, `ResizableMultiReaderRingBuffer`,
//! and `FanoutPublisherBridge` (#1888).

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  attributes::SubscriptionTimeoutMode,
  boundary::{FanoutPublisherBridge, Publisher, Subscriber, Subscription},
  buffer::{BufferFactory, FixedSizeBuffer, ResizableMultiReaderRingBuffer, StreamBuffer},
  error::{StreamError, SubscriptionTimeoutError},
};
use fraktor_stream_kernel_domain::buffer::{BufferAllocationKind, BufferSelection, ModuloRebase};

#[derive(Default)]
struct RecordingSubscriber {
  items: Mutex<Vec<u32>>,
  completed: Mutex<bool>,
  error: Mutex<Option<StreamError>>,
  sub: Mutex<Option<Arc<dyn Subscription>>>,
}

impl RecordingSubscriber {
  fn new() -> Arc<Self> {
    Arc::new(Self::default())
  }

  fn request(&self, n: i64) {
    if let Some(sub) = self.sub.lock().unwrap().clone() {
      sub.request(n);
    }
  }

  fn cancel(&self) {
    if let Some(sub) = self.sub.lock().unwrap().clone() {
      sub.cancel();
    }
  }
}

impl Subscriber<u32> for RecordingSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
    *self.sub.lock().unwrap() = Some(subscription);
  }

  fn on_next(&self, element: u32) {
    self.items.lock().unwrap().push(element);
  }

  fn on_error(&self, error: StreamError) {
    *self.error.lock().unwrap() = Some(error);
  }

  fn on_complete(&self) {
    *self.completed.lock().unwrap() = true;
  }
}

#[test]
fn fanout_ring_buffer_runs_replay() {
  // Witness 1 (SCN-SFB-001, SCN-SFB-002): ringBufferGrowCursorAndRebaseTest
  let buf_bounded = BufferFactory::create::<u32>(256, 128).unwrap();
  assert_eq!(buf_bounded.allocation_kind(), BufferAllocationKind::Bounded);
  assert!(BufferFactory::create::<u32>(0, 128).is_err());

  let mut ring = ResizableMultiReaderRingBuffer::<u32>::new(2, 4).unwrap();
  let c1 = ring.init_cursor();
  assert!(ring.write(1));
  assert!(ring.write(2));
  assert_eq!(ring.capacity(), 2);
  let c2 = ring.init_cursor();
  assert_eq!(ring.read(c1).unwrap(), 1);
  assert!(ring.write(3));
  assert!(ring.write(4));
  // Growth doubled capacity to 4 and rebased indices while preserving unread counts
  assert_eq!(ring.capacity(), 4);
  assert_eq!(ring.remaining_for(c1), 3);
  assert_eq!(ring.remaining_for(c2), 4);
  ring.on_cursor_removed(c1);
  assert_eq!(ring.read(c2).unwrap(), 1);

  // Modulo wrap-around rebase
  let mut mod_buf = FixedSizeBuffer::<u32>::new(3).unwrap();
  assert_eq!(mod_buf.allocation_kind(), BufferAllocationKind::ModuloFixed);
  mod_buf.set_rebase_threshold(10);
  mod_buf.advance_indices_for_wrap_test(9);
  mod_buf.enqueue(10).unwrap();
  mod_buf.enqueue(20).unwrap();
  assert_eq!(mod_buf.dequeue(), Some(10));
  assert_eq!(mod_buf.dequeue(), Some(20));
  assert!(mod_buf.read_idx() < 10);

  // Witness 2 (SCN-SFB-002): ringBufferRejectsWriteWhenFullTest
  let mut full_ring = ResizableMultiReaderRingBuffer::<u32>::new(2, 4).unwrap();
  let _fc = full_ring.init_cursor();
  for i in 0..4 {
    assert!(full_ring.write(i));
  }
  assert!(!full_ring.write(99));
  assert_eq!(full_ring.len(), 4);

  // Witness 3 (SCN-SFB-003): fanoutPartialCancelAndLateSubscriberTest
  let bridge = FanoutPublisherBridge::<u32>::new(2, 4, SubscriptionTimeoutMode::Cancel).unwrap();
  let s1 = RecordingSubscriber::new();
  let s2 = RecordingSubscriber::new();
  bridge.subscribe(s1.clone());
  bridge.subscribe(s2.clone());
  assert_eq!(bridge.subscriber_count(), 2);
  s1.cancel();
  assert_eq!(bridge.subscriber_count(), 1);
  assert!(!bridge.is_stage_completed());
  assert!(bridge.push_upstream(10));
  s2.request(1);
  assert_eq!(*s2.items.lock().unwrap(), vec![10]);
  bridge.complete_upstream();
  assert!(*s2.completed.lock().unwrap());
  assert!(bridge.is_stage_completed());
  let late = RecordingSubscriber::new();
  bridge.subscribe(late.clone());
  assert!(*late.completed.lock().unwrap());

  // Witness 4 (SCN-SFB-003): fanoutBothCursorsDrainAndLateSubWhileNonEmptyTest
  let bridge2 = FanoutPublisherBridge::<u32>::new(2, 4, SubscriptionTimeoutMode::Cancel).unwrap();
  let a = RecordingSubscriber::new();
  let b = RecordingSubscriber::new();
  bridge2.subscribe(a.clone());
  bridge2.subscribe(b.clone());
  assert!(bridge2.push_upstream(7));
  bridge2.complete_upstream();
  a.request(1);
  b.request(1);
  assert_eq!(*a.items.lock().unwrap(), vec![7]);
  assert_eq!(*b.items.lock().unwrap(), vec![7]);
  assert!(*a.completed.lock().unwrap());
  assert!(*b.completed.lock().unwrap());

  // Witness 5 (SCN-SFB-003): fanoutLastSubscriberCancelShutsDownTest
  let bridge3 = FanoutPublisherBridge::<u32>::new(2, 4, SubscriptionTimeoutMode::Cancel).unwrap();
  let only = RecordingSubscriber::new();
  bridge3.subscribe(only.clone());
  only.cancel();
  assert!(bridge3.is_stage_completed());

  // Witness 6 (SCN-SFB-003): fanoutTimeoutModesAndFailTest
  let bridge_warn = FanoutPublisherBridge::<u32>::new(2, 4, SubscriptionTimeoutMode::Warn).unwrap();
  bridge_warn.on_subscription_timeout();
  assert_eq!(bridge_warn.warn_count(), 1);
  assert!(!bridge_warn.is_stage_failed());
  let after_warn = RecordingSubscriber::new();
  bridge_warn.subscribe(after_warn.clone());
  assert!(after_warn.error.lock().unwrap().is_none());

  let bridge_cancel = FanoutPublisherBridge::<u32>::new(2, 4, SubscriptionTimeoutMode::Cancel).unwrap();
  bridge_cancel.on_subscription_timeout();
  assert!(bridge_cancel.is_stage_failed());
  let late_to = RecordingSubscriber::new();
  bridge_cancel.subscribe(late_to.clone());
  assert!(late_to.error.lock().unwrap().as_ref().unwrap().downcast_ref::<SubscriptionTimeoutError>().is_some());

  // Witness 7 (SCN-SFB-003): fanoutUpstreamFailLateSubscriberTest
  let bridge_fail = FanoutPublisherBridge::<u32>::new(2, 4, SubscriptionTimeoutMode::Cancel).unwrap();
  bridge_fail.fail_upstream(StreamError::from_message("upstream-boom"));
  assert!(bridge_fail.is_stage_failed());
  let late_fail = RecordingSubscriber::new();
  bridge_fail.subscribe(late_fail.clone());
  assert!(late_fail.error.lock().unwrap().is_some());
}

#[test]
fn fanout_ring_buffer_rejects_broken_modes() {
  // Negative control 1 & 2 (bugBufferSelectionWrongKindTest, bugZeroSizeBufferAcceptedTest)
  assert_eq!(BufferSelection::select(0, 128), None);
  assert_eq!(BufferSelection::select(16, 128), Some(BufferAllocationKind::PowerOfTwoFixed));
  assert_eq!(BufferSelection::select(256, 128), Some(BufferAllocationKind::Bounded));

  // Negative control 3 & 4 (bugRingWriteOverflowsMaxCapTest, bugFullWriteReportsSuccessTest)
  let mut ring = ResizableMultiReaderRingBuffer::<u32>::new(2, 4).unwrap();
  let c = ring.init_cursor();
  for i in 0..4 {
    assert!(ring.write(i));
  }
  assert!(!ring.write(5));
  assert_eq!(ring.len(), 4);
  assert_eq!(ring.remaining_for(c), 4);

  // Negative control 5 (bugRebaseDropsCursorOffsetTest)
  let shift = ModuloRebase::compute_shift(10, 3).unwrap();
  assert_eq!(shift, 9);
  let rebased = ModuloRebase::rebase_indices(10, 12, shift).unwrap();
  assert_eq!(rebased.write_idx - rebased.read_idx, 2);
  assert_eq!(rebased.read_idx % 3, 10 % 3);

  // Negative control 6 (bugCancelOneKillsAllSubscribersTest)
  let bridge = FanoutPublisherBridge::<u32>::new(2, 4, SubscriptionTimeoutMode::Cancel).unwrap();
  let s1 = RecordingSubscriber::new();
  let s2 = RecordingSubscriber::new();
  bridge.subscribe(s1.clone());
  bridge.subscribe(s2.clone());
  s1.cancel();
  assert!(!bridge.is_stage_completed());
  assert_eq!(bridge.subscriber_count(), 1);

  // Negative control 7 (bugLateSubscriberWrongTerminalSignalTest)
  bridge.fail_upstream(StreamError::from_message("fail-late"));
  let late = RecordingSubscriber::new();
  bridge.subscribe(late.clone());
  assert!(late.error.lock().unwrap().is_some());
  assert!(!*late.completed.lock().unwrap());

  // Negative control 8 (bugWarnTimeoutFailsStageTest)
  let bridge_warn = FanoutPublisherBridge::<u32>::new(2, 4, SubscriptionTimeoutMode::Warn).unwrap();
  bridge_warn.on_subscription_timeout();
  assert!(!bridge_warn.is_stage_failed());
}
