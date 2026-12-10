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
  pending_error: Option<StreamError>,
}

enum FanoutUpstreamState {
  Active,
  Completed,
  Failed,
}

struct FanoutBridgeState<T> {
  ring: ResizableMultiReaderRingBuffer<Arc<T>>,
  next_sub_id: u64,
  subscribers: BTreeMap<u64, FanoutSubEntry<T>>,
  ever_subscribed: bool,
  upstream_state: FanoutUpstreamState,
  stage_completed: bool,
  stage_failed: Option<StreamError>,
  timeout_mode: SubscriptionTimeoutMode,
  timeout_millis: u64,
  warn_count: u32,
  draining: bool,
}

enum FanoutDelivery<T> {
  Next(Arc<dyn Subscriber<T>>, Arc<T>),
  Complete(Arc<dyn Subscriber<T>>),
  Error(Arc<dyn Subscriber<T>>, StreamError),
}

struct FanoutSubscription<T: Clone + Send + Sync + 'static> {
  bridge: Weak<FanoutPublisherBridge<T>>,
  sub_id: u64,
}

impl<T: Clone + Send + Sync + 'static> Subscription for FanoutSubscription<T> {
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
///
/// Elements are stored as `Arc<T>` so user `T::clone()` and `T::drop()` run strictly outside
/// the internal [`LockCell`], and all subscriber notifications (including invalid-request
/// errors) are serialized through a single non-reentrant `drain` loop.
pub struct FanoutPublisherBridge<T: Clone + Send + Sync + 'static> {
  self_ref: LockCell<Option<Weak<Self>>>,
  state: LockCell<FanoutBridgeState<T>>,
}

impl<T: Clone + Send + Sync + 'static> FanoutPublisherBridge<T> {
  /// Creates a fanout publisher bridge with validated power-of-two ring buffer bounds
  /// and default 5000ms subscription timeout.
  pub fn new(
    initial_size: u32,
    max_size: u32,
    timeout_mode: SubscriptionTimeoutMode,
  ) -> Result<Arc<Self>, StreamError> {
    Self::with_timeout(initial_size, max_size, timeout_mode, 5_000)
  }

  /// Creates a fanout publisher bridge with explicit `timeout_millis`.
  pub fn with_timeout(
    initial_size: u32,
    max_size: u32,
    timeout_mode: SubscriptionTimeoutMode,
    timeout_millis: u64,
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
        timeout_millis,
        warn_count: 0,
        draining: false,
      }),
    });
    let weak = Arc::downgrade(&bridge);
    let prev = bridge.self_ref.with(|slot| slot.replace(weak));
    drop(prev);
    Ok(bridge)
  }

  /// Returns the configured subscription timeout duration in milliseconds.
  #[must_use]
  pub fn timeout_millis(&self) -> u64 {
    self.state.with(|st| st.timeout_millis)
  }

  /// Evaluates elapsed time against `timeout_millis` and triggers timeout handling once elapsed.
  pub fn check_timeout(&self, elapsed_millis: u64) {
    let should_fire = self.state.with(|st| elapsed_millis >= st.timeout_millis);
    if should_fire {
      self.on_subscription_timeout();
    }
  }

  /// Pushes an upstream element into the shared ring buffer. Returns `false` if full at `max_size`.
  pub fn push_upstream(&self, elem: T) -> bool {
    let mut pending = Some(Arc::new(elem));
    let (accepted, rejected) = self.state.with(|st| {
      if st.stage_completed || st.stage_failed.is_some() || !matches!(st.upstream_state, FanoutUpstreamState::Active) {
        return (false, pending.take());
      }
      if let Some(val) = pending.take() {
        return match st.ring.try_write(val) {
          | Ok(()) => (true, None),
          | Err(returned) => (false, Some(returned)),
        };
      }
      (false, None)
    });
    drop(pending);
    drop(rejected);
    if accepted {
      self.drain();
    }
    accepted
  }

  /// Signals upstream completion; active subscribers drain remaining buffered items before
  /// completing.
  pub fn complete_upstream(&self) {
    self.state.with(|st| {
      if !st.stage_completed && matches!(st.upstream_state, FanoutUpstreamState::Active) {
        st.upstream_state = FanoutUpstreamState::Completed;
        if st.subscribers.is_empty() && st.ring.is_empty() {
          st.stage_completed = true;
        }
      }
    });
    self.drain();
  }

  /// Signals upstream failure; ignored once the stage has already completed normally.
  pub fn fail_upstream(&self, error: StreamError) {
    let mut err_opt = Some(error);
    self.state.with(|st| {
      if !st.stage_completed && st.stage_failed.is_none() && matches!(st.upstream_state, FanoutUpstreamState::Active) {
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
    self.state.with(|st| {
      let Some(entry) = st.subscribers.get_mut(&sub_id) else {
        return;
      };
      if entry.pending_error.is_some() {
        return;
      }
      match entry.demand.add_saturating(n) {
        | Ok(next) => {
          entry.demand = next;
        },
        | Err(_) => {
          entry.pending_error = Some(StreamError::from_error(SpecViolationError::non_positive_request()));
        },
      }
    });
    self.drain();
  }

  fn cancel_sub(&self, sub_id: u64) {
    let (dropped_sub, reclaimed) = self.state.with(|st| {
      let removed = st.subscribers.remove(&sub_id);
      if let Some(entry) = removed {
        let reclaimed = st.ring.remove_cursor_reclaiming(entry.cursor);
        if st.subscribers.is_empty() && st.ever_subscribed {
          st.stage_completed = true;
          st.upstream_state = FanoutUpstreamState::Completed;
        }
        (Some(entry.subscriber), reclaimed)
      } else {
        (None, Vec::new())
      }
    });
    drop(dropped_sub);
    drop(reclaimed);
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
      let (delivery, reclaimed) = self.next_delivery_step();
      drop(reclaimed);
      let Some(item) = delivery else {
        break;
      };
      match item {
        | FanoutDelivery::Next(sub, elem_arc) => {
          let cloned = (*elem_arc).clone();
          drop(elem_arc);
          sub.on_next(cloned);
        },
        | FanoutDelivery::Complete(sub) => sub.on_complete(),
        | FanoutDelivery::Error(sub, err) => sub.on_error(err),
      }
    }
  }

  fn next_delivery_step(&self) -> (Option<FanoutDelivery<T>>, Vec<Arc<T>>) {
    self.state.with(|st| {
      if let Some(err) = st.stage_failed.clone() {
        let target_id = st.subscribers.iter().find_map(|(&id, entry)| if entry.subscribing { None } else { Some(id) });
        if let Some(id) = target_id {
          if let Some(entry) = st.subscribers.remove(&id) {
            let reclaimed = st.ring.remove_cursor_reclaiming(entry.cursor);
            return (Some(FanoutDelivery::Error(entry.subscriber, err)), reclaimed);
          }
        }
        st.draining = false;
        return (None, Vec::new());
      }

      let pending_err_id = st.subscribers.iter().find_map(|(&id, entry)| {
        if !entry.subscribing && entry.pending_error.is_some() {
          Some(id)
        } else {
          None
        }
      });
      if let Some(id) = pending_err_id {
        if let Some(mut entry) = st.subscribers.remove(&id) {
          let reclaimed = st.ring.remove_cursor_reclaiming(entry.cursor);
          if st.subscribers.is_empty() && st.ever_subscribed {
            st.stage_completed = true;
            st.upstream_state = FanoutUpstreamState::Completed;
          }
          if let Some(err) = entry.pending_error.take() {
            return (Some(FanoutDelivery::Error(entry.subscriber, err)), reclaimed);
          }
          return (None, reclaimed);
        }
      }

      let ids: Vec<u64> = st.subscribers.keys().copied().collect();
      for id in ids {
        let Some(entry) = st.subscribers.get_mut(&id) else {
          continue;
        };
        if entry.subscribing {
          continue;
        }
        if st.ring.remaining_for(entry.cursor) > 0 {
          if let Some(next_demand) = entry.demand.consume_one() {
            if let Ok((elem_arc, reclaimed)) = st.ring.read_reclaiming(entry.cursor) {
              entry.demand = next_demand;
              return (Some(FanoutDelivery::Next(entry.subscriber.clone(), elem_arc)), reclaimed);
            }
          }
        }
        if matches!(st.upstream_state, FanoutUpstreamState::Completed) && st.ring.remaining_for(entry.cursor) == 0 {
          if let Some(entry) = st.subscribers.remove(&id) {
            let reclaimed = st.ring.remove_cursor_reclaiming(entry.cursor);
            if st.subscribers.is_empty() && st.ring.is_empty() {
              st.stage_completed = true;
            }
            return (Some(FanoutDelivery::Complete(entry.subscriber)), reclaimed);
          }
        }
      }
      if matches!(st.upstream_state, FanoutUpstreamState::Completed) && st.subscribers.is_empty() && st.ring.is_empty()
      {
        st.stage_completed = true;
      }
      st.draining = false;
      (None, Vec::new())
    })
  }
}

impl<T: Clone + Send + Sync + 'static> Publisher<T> for FanoutPublisherBridge<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) {
    let mut sub_opt = Some(subscriber.clone());
    let (outcome, prev_entry) = self.state.with(|st| {
      if let Some(err) = st.stage_failed.clone() {
        return (Err(Some(err)), None);
      }
      if st.stage_completed || (matches!(st.upstream_state, FanoutUpstreamState::Completed) && st.ring.is_empty()) {
        return (Err(None), None);
      }
      let id = st.next_sub_id;
      st.next_sub_id += 1;
      let cursor = st.ring.init_cursor();
      st.ever_subscribed = true;
      let prev = sub_opt.take().and_then(|sub| {
        st.subscribers.insert(
          id,
          FanoutSubEntry {
            subscriber: sub,
            cursor,
            demand: BoundaryDemand::zero(),
            subscribing: true,
            pending_error: None,
          },
        )
      });
      (Ok(id), prev)
    });
    drop(prev_entry);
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
