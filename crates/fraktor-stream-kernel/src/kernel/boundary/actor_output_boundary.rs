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

//! Island output boundary enforcing `BoundaryDemand` (`ActorOutputBoundary`,
//! `ActorGraphInterpreter.scala:426-607`).

use alloc::{boxed::Box, collections::VecDeque};

use fraktor_stream_kernel_domain::boundary::BoundaryDemand;

use super::{NoopSubscription, Publisher, Subscriber, Subscription};
use crate::kernel::{
  error::{SpecViolationError, StreamError},
  sync::{Arc, LockCell, Weak},
};

struct OutputBoundaryState<T> {
  subscriber: Option<Arc<dyn Subscriber<T>>>,
  demand: BoundaryDemand,
  pending_elements: VecDeque<T>,
  upstream_completed: bool,
  upstream_error: Option<StreamError>,
  downstream_cancelled: bool,
  delivered: u64,
  total_requested: u64,
  failed: bool,
  terminal_sent: bool,
}

enum DrainItem<T> {
  Next(T),
  Complete,
  Error(StreamError),
}

struct OutputBoundarySubscription<T> {
  boundary: LockCell<Option<Arc<ActorOutputBoundary<T>>>>,
}

impl<T: Send + 'static> Subscription for OutputBoundarySubscription<T> {
  fn request(&self, n: i64) {
    let boundary = self.boundary.with(|slot| slot.clone());
    if let Some(boundary) = boundary {
      boundary.request_more(n);
    }
  }

  fn cancel(&self) {
    let boundary = self.boundary.with(Option::take);
    if let Some(boundary) = boundary {
      boundary.cancel_downstream();
    }
  }
}

/// Output boundary publisher backed by [`BoundaryDemand`] and closed-section [`LockCell`].
///
/// Never invokes [`Subscriber`] callbacks while holding the lock.
pub struct ActorOutputBoundary<T> {
  self_ref: LockCell<Option<Weak<Self>>>,
  state: LockCell<OutputBoundaryState<T>>,
}

impl<T: Send + 'static> ActorOutputBoundary<T> {
  /// Creates an `Arc<ActorOutputBoundary<T>>` with zero initial demand.
  #[must_use]
  pub fn new() -> Arc<Self> {
    let boundary = Arc::new(Self {
      self_ref: LockCell::new(None),
      state: LockCell::new(OutputBoundaryState {
        subscriber: None,
        demand: BoundaryDemand::zero(),
        pending_elements: VecDeque::new(),
        upstream_completed: false,
        upstream_error: None,
        downstream_cancelled: false,
        delivered: 0,
        total_requested: 0,
        failed: false,
        terminal_sent: false,
      }),
    });
    let weak = Arc::downgrade(&boundary);
    boundary.self_ref.with(|slot| {
      *slot = Some(weak);
    });
    boundary
  }

  /// Enqueues an upstream element to be emitted only when downstream demand > 0.
  pub fn offer_upstream(&self, element: T) {
    self.state.with(|st| {
      if !st.downstream_cancelled && !st.upstream_completed {
        st.pending_elements.push_back(element);
      }
    });
    self.drain();
  }

  /// Signals upstream completion (`ActorGraphInterpreter.scala:517-525`).
  pub fn complete_upstream(&self) {
    self.state.with(|st| {
      if !st.downstream_cancelled && !st.upstream_completed {
        st.upstream_completed = true;
      }
    });
    self.drain();
  }

  /// Signals upstream failure (`ActorGraphInterpreter.scala:527-535`).
  pub fn fail_upstream(&self, error: StreamError) {
    self.state.with(|st| {
      if !st.downstream_cancelled && !st.upstream_completed {
        st.upstream_completed = true;
        st.upstream_error = Some(error);
        st.failed = true;
      }
    });
    self.drain();
  }

  /// Processes `Subscription::request(elements)` (`ActorGraphInterpreter.scala:584-594`).
  pub fn request_more(&self, elements: i64) {
    let non_positive_sub = self.state.with(|st| {
      if st.downstream_cancelled || st.terminal_sent {
        return None;
      }
      match st.demand.add_saturating(elements) {
        | Ok(next) => {
          st.demand = next;
          st.total_requested = st.total_requested.saturating_add(elements as u64);
          None
        },
        | Err(_) => {
          st.downstream_cancelled = true;
          st.upstream_completed = true;
          st.failed = true;
          st.terminal_sent = true;
          st.pending_elements.clear();
          st.subscriber.take()
        },
      }
    });
    if let Some(sub) = non_positive_sub {
      sub.on_error(StreamError::from_error(SpecViolationError::non_positive_request()));
      return;
    }
    self.drain();
  }

  /// Processes `Subscription::cancel()` (`ActorGraphInterpreter.scala:596-603`).
  pub fn cancel_downstream(&self) {
    let dropped_sub = self.state.with(|st| {
      st.downstream_cancelled = true;
      st.pending_elements.clear();
      st.subscriber.take()
    });
    drop(dropped_sub);
  }

  /// Returns current remaining downstream demand.
  #[must_use]
  pub fn remaining_demand(&self) -> i64 {
    self.state.with(|st| st.demand.remaining())
  }

  /// Returns total elements delivered to the downstream subscriber.
  #[must_use]
  pub fn delivered_count(&self) -> u64 {
    self.state.with(|st| st.delivered)
  }

  /// Returns total elements requested by the downstream subscriber.
  #[must_use]
  pub fn total_requested(&self) -> u64 {
    self.state.with(|st| st.total_requested)
  }

  /// Returns whether downstream has cancelled.
  #[must_use]
  pub fn is_downstream_cancelled(&self) -> bool {
    self.state.with(|st| st.downstream_cancelled)
  }

  /// Returns whether upstream has completed.
  #[must_use]
  pub fn is_upstream_completed(&self) -> bool {
    self.state.with(|st| st.upstream_completed)
  }

  /// Returns whether the output boundary entered a failed terminal state.
  #[must_use]
  pub fn is_failed(&self) -> bool {
    self.state.with(|st| st.failed)
  }

  fn drain(&self) {
    loop {
      let next = self.state.with(|st| {
        if st.downstream_cancelled || st.terminal_sent {
          return None;
        }
        let sub = st.subscriber.clone()?;
        if !st.pending_elements.is_empty() {
          if let Some(next_demand) = st.demand.consume_one() {
            let elem = st.pending_elements.pop_front()?;
            st.demand = next_demand;
            st.delivered += 1;
            return Some((sub, DrainItem::Next(elem)));
          }
          return None;
        }
        if st.upstream_completed {
          st.terminal_sent = true;
          let sub = st.subscriber.take()?;
          if let Some(err) = st.upstream_error.take() {
            return Some((sub, DrainItem::Error(err)));
          }
          return Some((sub, DrainItem::Complete));
        }
        None
      });
      let Some((sub, item)) = next else {
        break;
      };
      match item {
        | DrainItem::Next(elem) => sub.on_next(elem),
        | DrainItem::Complete => sub.on_complete(),
        | DrainItem::Error(err) => sub.on_error(err),
      }
    }
  }
}

impl<T: Send + 'static> Publisher<T> for ActorOutputBoundary<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) {
    let (accepted, prev_subscriber) = self.state.with(|st| {
      if st.subscriber.is_none() && !st.downstream_cancelled && !st.terminal_sent {
        let prev = st.subscriber.replace(subscriber.clone());
        (true, prev)
      } else {
        (false, None)
      }
    });
    drop(prev_subscriber);
    if accepted {
      let boundary = self.self_ref.with(|slot| slot.as_ref().and_then(Weak::upgrade));
      if let Some(boundary) = boundary {
        let sub: Box<dyn Subscription> =
          Box::new(OutputBoundarySubscription { boundary: LockCell::new(Some(boundary)) });
        subscriber.on_subscribe(Arc::from(sub));
        self.drain();
      }
    } else {
      let sub: Box<dyn Subscription> = Box::new(NoopSubscription);
      subscriber.on_subscribe(Arc::from(sub));
      subscriber.on_error(StreamError::from_message("ActorOutputBoundary only supports one subscriber"));
    }
  }
}
