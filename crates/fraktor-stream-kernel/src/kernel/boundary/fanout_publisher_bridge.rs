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

//! Multi-subscriber fanout publisher bridge (`FanoutPublisherBridgeStage.scala:45-246`).

use alloc::{boxed::Box, collections::BTreeMap, vec::Vec};

use fraktor_stream_kernel_domain::boundary::BoundaryDemand;

use super::{NoopSubscription, Publisher, Subscriber, Subscription};
use crate::kernel::{
  attributes::SubscriptionTimeoutMode,
  buffer::{ResizableMultiReaderRingBuffer, RingCursor},
  error::{SpecViolationError, StreamError, SubscriptionTimeoutError},
  sync::{Arc, LockCell, Weak},
};

struct FanoutSubEntry<T> {
  subscriber: Arc<dyn Subscriber<T>>,
  cursor: RingCursor,
  demand: BoundaryDemand,
  subscribing: bool,
}

enum FanoutUpstreamState {
  Active,
  Completed,
  Failed,
}

struct FanoutBridgeState<T> {
  ring: ResizableMultiReaderRingBuffer<T>,
  next_sub_id: u64,
  subscribers: BTreeMap<u64, FanoutSubEntry<T>>,
  ever_subscribed: bool,
  upstream_state: FanoutUpstreamState,
  stage_completed: bool,
  stage_failed: Option<StreamError>,
  timeout_mode: SubscriptionTimeoutMode,
  warn_count: u32,
  draining: bool,
}

enum FanoutDelivery<T> {
  Next(Arc<dyn Subscriber<T>>, T),
  Complete(Arc<dyn Subscriber<T>>),
  Error(Arc<dyn Subscriber<T>>, StreamError),
}

struct FanoutSubscription<T: Clone + Send + 'static> {
  bridge: Weak<FanoutPublisherBridge<T>>,
  sub_id: u64,
}

impl<T: Clone + Send + 'static> Subscription for FanoutSubscription<T> {
  fn request(&self, n: i64) {
    if let Some(bridge) = self.bridge.upgrade() {
      bridge.request_from(self.sub_id, n);
    }
  }

  fn cancel(&self) {
    if let Some(bridge) = self.bridge.upgrade() {
      bridge.cancel_sub(self.sub_id);
    }
  }
}

/// Multi-subscriber fanout publisher backed by [`ResizableMultiReaderRingBuffer`].
pub struct FanoutPublisherBridge<T: Clone + Send + 'static> {
  self_ref: LockCell<Option<Weak<Self>>>,
  state: LockCell<FanoutBridgeState<T>>,
}

impl<T: Clone + Send + 'static> FanoutPublisherBridge<T> {
  /// Creates a fanout publisher bridge with validated power-of-two ring buffer bounds.
  pub fn new(
    initial_size: u32,
    max_size: u32,
    timeout_mode: SubscriptionTimeoutMode,
  ) -> Result<Arc<Self>, StreamError> {
    let ring = ResizableMultiReaderRingBuffer::new(initial_size, max_size)?;
    let bridge = Arc::new(Self {
      self_ref: LockCell::new(None),
      state: LockCell::new(FanoutBridgeState {
        ring,
        next_sub_id: 1,
        subscribers: BTreeMap::new(),
        ever_subscribed: false,
        upstream_state: FanoutUpstreamState::Active,
        stage_completed: false,
        stage_failed: None,
        timeout_mode,
        warn_count: 0,
        draining: false,
      }),
    });
    let weak = Arc::downgrade(&bridge);
    let prev = bridge.self_ref.with(|slot| slot.replace(weak));
    drop(prev);
    Ok(bridge)
  }

  /// Pushes an upstream element into the shared ring buffer. Returns `false` if full at `max_size`.
  pub fn push_upstream(&self, elem: T) -> bool {
    let mut pending = Some(elem);
    let accepted = self.state.with(|st| {
      if st.stage_completed || st.stage_failed.is_some() || !matches!(st.upstream_state, FanoutUpstreamState::Active) {
        return false;
      }
      if let Some(val) = pending.take() {
        if st.ring.write(val) {
          return true;
        }
      }
      false
    });
    drop(pending);
    if accepted {
      self.drain();
    }
    accepted
  }

  /// Signals upstream completion; active subscribers drain remaining buffered items before completing.
  pub fn complete_upstream(&self) {
    self.state.with(|st| {
      if matches!(st.upstream_state, FanoutUpstreamState::Active) {
        st.upstream_state = FanoutUpstreamState::Completed;
        if st.subscribers.is_empty() && st.ring.is_empty() {
          st.stage_completed = true;
        }
      }
    });
    self.drain();
  }

  /// Signals upstream failure; active and future subscribers receive `error`.
  pub fn fail_upstream(&self, error: StreamError) {
    let mut err_opt = Some(error);
    self.state.with(|st| {
      if matches!(st.upstream_state, FanoutUpstreamState::Active) {
        if let Some(err) = err_opt.take() {
          st.upstream_state = FanoutUpstreamState::Failed;
          st.stage_failed = Some(err);
        }
      }
    });
    drop(err_opt);
    self.drain();
  }

  /// Fires the subscription timeout timer (`FanoutPublisherBridgeStage.scala:97-113`).
  pub fn on_subscription_timeout(&self) {
    self.state.with(|st| {
      if st.ever_subscribed || st.stage_completed || st.stage_failed.is_some() {
        return;
      }
      match st.timeout_mode {
        | SubscriptionTimeoutMode::Cancel => {
          let err = StreamError::from_error(SubscriptionTimeoutError::new(
            "FanoutPublisherBridgeStage subscription timeout expired",
          ));
          st.upstream_state = FanoutUpstreamState::Failed;
          st.stage_failed = Some(err);
        },
        | SubscriptionTimeoutMode::Warn => {
          st.warn_count = st.warn_count.saturating_add(1);
        },
        | SubscriptionTimeoutMode::Noop => {},
      }
    });
    self.drain();
  }

  /// Returns the number of currently active subscribers.
  #[must_use]
  pub fn subscriber_count(&self) -> usize {
    self.state.with(|st| st.subscribers.len())
  }

  /// Returns `true` if the stage has completed normally.
  #[must_use]
  pub fn is_stage_completed(&self) -> bool {
    self.state.with(|st| st.stage_completed)
  }

  /// Returns `true` if the stage has failed.
  #[must_use]
  pub fn is_stage_failed(&self) -> bool {
    self.state.with(|st| st.stage_failed.is_some())
  }

  /// Returns how many subscription-timeout warnings have been emitted (`Warn` mode).
  #[must_use]
  pub fn warn_count(&self) -> u32 {
    self.state.with(|st| st.warn_count)
  }

  /// Returns the current number of buffered elements in the ring buffer.
  #[must_use]
  pub fn buffered_len(&self) -> usize {
    self.state.with(|st| st.ring.len())
  }

  fn request_from(&self, sub_id: u64, n: i64) {
    let invalid_sub = self.state.with(|st| {
      let entry = st.subscribers.get_mut(&sub_id)?;
      match entry.demand.add_saturating(n) {
        | Ok(next) => {
          entry.demand = next;
          None
        },
        | Err(_) => {
          let removed = st.subscribers.remove(&sub_id);
          if let Some(rem) = removed {
            st.ring.on_cursor_removed(rem.cursor);
            if st.subscribers.is_empty() && st.ever_subscribed {
              st.stage_completed = true;
            }
            return Some(rem.subscriber);
          }
          None
        },
      }
    });
    if let Some(sub) = invalid_sub {
      sub.on_error(StreamError::from_error(SpecViolationError::non_positive_request()));
    }
    self.drain();
  }

  fn cancel_sub(&self, sub_id: u64) {
    let dropped_sub = self.state.with(|st| {
      let removed = st.subscribers.remove(&sub_id);
      if let Some(entry) = removed {
        st.ring.on_cursor_removed(entry.cursor);
        if st.subscribers.is_empty() && st.ever_subscribed {
          st.stage_completed = true;
        }
        Some(entry.subscriber)
      } else {
        None
      }
    });
    drop(dropped_sub);
  }

  fn drain(&self) {
    let acquired = self.state.with(|st| {
      if st.draining {
        return false;
      }
      st.draining = true;
      true
    });
    if !acquired {
      return;
    }

    loop {
      let deliveries = self.collect_next_deliveries();
      if deliveries.is_empty() {
        break;
      }
      for item in deliveries {
        match item {
          | FanoutDelivery::Next(sub, elem) => sub.on_next(elem),
          | FanoutDelivery::Complete(sub) => sub.on_complete(),
          | FanoutDelivery::Error(sub, err) => sub.on_error(err),
        }
      }
    }
  }

  fn collect_next_deliveries(&self) -> Vec<FanoutDelivery<T>> {
    self.state.with(|st| {
      let mut out = Vec::new();
      if let Some(err) = st.stage_failed.clone() {
        let ids: Vec<u64> = st.subscribers.keys().copied().collect();
        for id in ids {
          if let Some(entry) = st.subscribers.get(&id) {
            if entry.subscribing {
              continue;
            }
          }
          if let Some(entry) = st.subscribers.remove(&id) {
            st.ring.on_cursor_removed(entry.cursor);
            out.push(FanoutDelivery::Error(entry.subscriber, err.clone()));
          }
        }
        if out.is_empty() {
          st.draining = false;
        }
        return out;
      }

      let ids: Vec<u64> = st.subscribers.keys().copied().collect();
      let mut to_complete = Vec::new();
      for id in ids {
        let Some(entry) = st.subscribers.get_mut(&id) else {
          continue;
        };
        if entry.subscribing {
          continue;
        }
        if st.ring.remaining_for(entry.cursor) > 0 {
          if let Some(next_demand) = entry.demand.consume_one() {
            if let Ok(elem) = st.ring.read(entry.cursor) {
              entry.demand = next_demand;
              out.push(FanoutDelivery::Next(entry.subscriber.clone(), elem));
              continue;
            }
          }
        }
        if matches!(st.upstream_state, FanoutUpstreamState::Completed) && st.ring.remaining_for(entry.cursor) == 0 {
          to_complete.push(id);
        }
      }
      for id in to_complete {
        if let Some(entry) = st.subscribers.remove(&id) {
          st.ring.on_cursor_removed(entry.cursor);
          out.push(FanoutDelivery::Complete(entry.subscriber));
        }
      }
      if matches!(st.upstream_state, FanoutUpstreamState::Completed) && st.subscribers.is_empty() && st.ring.is_empty()
      {
        st.stage_completed = true;
      }
      if out.is_empty() {
        st.draining = false;
      }
      out
    })
  }
}

impl<T: Clone + Send + 'static> Publisher<T> for FanoutPublisherBridge<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) {
    let mut sub_opt = Some(subscriber.clone());
    let outcome = self.state.with(|st| {
      if let Some(err) = st.stage_failed.clone() {
        return Err(Some(err));
      }
      if st.stage_completed || (matches!(st.upstream_state, FanoutUpstreamState::Completed) && st.ring.is_empty()) {
        return Err(None);
      }
      let id = st.next_sub_id;
      st.next_sub_id += 1;
      let cursor = st.ring.init_cursor();
      st.ever_subscribed = true;
      if let Some(sub) = sub_opt.take() {
        let prev = st
          .subscribers
          .insert(id, FanoutSubEntry { subscriber: sub, cursor, demand: BoundaryDemand::zero(), subscribing: true });
        drop(prev);
      }
      Ok(id)
    });
    drop(sub_opt);

    match outcome {
      | Ok(sub_id) => {
        let weak = self.self_ref.with(|slot| slot.clone());
        if let Some(bridge) = weak {
          let sub: Box<dyn Subscription> = Box::new(FanoutSubscription { bridge, sub_id });
          subscriber.on_subscribe(Arc::from(sub));
        }
        self.state.with(|st| {
          if let Some(entry) = st.subscribers.get_mut(&sub_id) {
            entry.subscribing = false;
          }
        });
        self.drain();
      },
      | Err(Some(err)) => {
        let sub: Box<dyn Subscription> = Box::new(NoopSubscription);
        subscriber.on_subscribe(Arc::from(sub));
        subscriber.on_error(err);
      },
      | Err(None) => {
        let sub: Box<dyn Subscription> = Box::new(NoopSubscription);
        subscriber.on_subscribe(Arc::from(sub));
        subscriber.on_complete();
      },
    }
  }
}
