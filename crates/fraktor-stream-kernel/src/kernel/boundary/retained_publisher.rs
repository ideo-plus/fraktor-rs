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

//! `RetainedPublisher` keeping `Source::from_publisher` boundaries alive until termination/cancel
//! or abrupt materializer shutdown.

use alloc::boxed::Box;
use core::any::Any;

use super::{NoopSubscription, Publisher, Subscriber, Subscription};
use crate::kernel::{
  error::{AbruptTerminationError, StreamError},
  materializer::RetainedRegistry,
  sync::{Arc, LockCell, Weak},
};

struct RetainedSubState<T> {
  upstream: Option<Arc<dyn Subscription>>,
  downstream: Option<Arc<dyn Subscriber<T>>>,
  terminated: bool,
  aborted: bool,
}

impl<T: Send + 'static> RetainedSubState<T> {
  fn abort_shared(shared: &LockCell<Self>) {
    let (up, down) = shared.with(|st| {
      if st.terminated || st.aborted {
        return (None, None);
      }
      st.aborted = true;
      st.terminated = true;
      (st.upstream.take(), st.downstream.take())
    });
    if let Some(sub) = up {
      sub.cancel();
    }
    if let Some(down_sub) = down {
      down_sub.on_error(StreamError::from_error(AbruptTerminationError::new("StreamMaterializer shut down abruptly")));
    }
  }
}

struct ReleasingSubscription<T> {
  shared: Arc<LockCell<RetainedSubState<T>>>,
  inner: Arc<dyn Subscription>,
  registry: Weak<RetainedRegistry>,
  token: u64,
}

impl<T: Send + 'static> Subscription for ReleasingSubscription<T> {
  fn request(&self, n: i64) {
    let active = self.shared.with(|st| !st.terminated && !st.aborted);
    if active {
      self.inner.request(n);
    }
  }

  fn cancel(&self) {
    let (up, down) = self.shared.with(|st| {
      st.terminated = true;
      (st.upstream.take(), st.downstream.take())
    });
    drop(down);
    if let Some(sub) = up {
      sub.cancel();
    } else {
      self.inner.cancel();
    }
    if let Some(reg) = self.registry.upgrade() {
      reg.release(self.token);
    }
  }
}

struct ReleasingSubscriber<T> {
  shared: Arc<LockCell<RetainedSubState<T>>>,
  registry: Weak<RetainedRegistry>,
  token: u64,
}

impl<T: Send + 'static> Subscriber<T> for ReleasingSubscriber<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
    let mut sub_opt = Some(subscription.clone());
    let (aborted, down, prev_up) = self.shared.with(|st| {
      if st.aborted || st.terminated {
        (true, None, None)
      } else {
        let prev = core::mem::replace(&mut st.upstream, sub_opt.take());
        (false, st.downstream.clone(), prev)
      }
    });
    drop(prev_up);
    drop(sub_opt);
    if aborted {
      subscription.cancel();
      return;
    }
    if let Some(inner_sub) = down {
      let wrapped: Box<dyn Subscription> = Box::new(ReleasingSubscription {
        shared: self.shared.clone(),
        inner: subscription,
        registry: self.registry.clone(),
        token: self.token,
      });
      inner_sub.on_subscribe(Arc::from(wrapped));
    }
  }

  fn on_next(&self, element: T) {
    let down = self.shared.with(|st| if st.terminated || st.aborted { None } else { st.downstream.clone() });
    if let Some(inner_sub) = down {
      inner_sub.on_next(element);
    }
  }

  fn on_error(&self, error: StreamError) {
    let (up, down) = self.shared.with(|st| {
      if st.terminated || st.aborted {
        (None, None)
      } else {
        st.terminated = true;
        (st.upstream.take(), st.downstream.take())
      }
    });
    drop(up);
    if let Some(inner_sub) = down {
      inner_sub.on_error(error);
    }
    if let Some(reg) = self.registry.upgrade() {
      reg.release(self.token);
    }
  }

  fn on_complete(&self) {
    let (up, down) = self.shared.with(|st| {
      if st.terminated || st.aborted {
        (None, None)
      } else {
        st.terminated = true;
        (st.upstream.take(), st.downstream.take())
      }
    });
    drop(up);
    if let Some(inner_sub) = down {
      inner_sub.on_complete();
    }
    if let Some(reg) = self.registry.upgrade() {
      reg.release(self.token);
    }
  }
}

/// Adapts an external [`Publisher`] so each subscription owns its own retention token and
/// shutdown abort hook in [`StreamMaterializer`](crate::kernel::materializer::StreamMaterializer).
pub(crate) struct RetainedPublisher<T> {
  inner: Arc<dyn Publisher<T>>,
  registry: Weak<RetainedRegistry>,
}

impl<T: Send + 'static> RetainedPublisher<T> {
  /// Wraps `inner` with the retention `registry`.
  #[must_use]
  pub(crate) fn new(inner: Arc<dyn Publisher<T>>, registry: Weak<RetainedRegistry>) -> Self {
    Self { inner, registry }
  }
}

impl<T: Send + 'static> Publisher<T> for RetainedPublisher<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) {
    let shared = Arc::new(LockCell::new(RetainedSubState {
      upstream: None,
      downstream: Some(subscriber.clone()),
      terminated: false,
      aborted: false,
    }));
    let Some(reg) = self.registry.upgrade() else {
      let sub: Box<dyn Subscription> = Box::new(NoopSubscription);
      subscriber.on_subscribe(Arc::from(sub));
      subscriber
        .on_error(StreamError::from_error(AbruptTerminationError::new("StreamMaterializer shut down abruptly")));
      return;
    };
    let holder: Box<dyn Any + Send + Sync> = Box::new(self.inner.clone());
    let shared_for_shutdown = shared.clone();
    let on_shutdown: Box<dyn FnOnce() + Send> = Box::new(move || {
      RetainedSubState::abort_shared(&shared_for_shutdown);
    });
    match reg.try_retain_with_hooks(Arc::from(holder), Some(on_shutdown), None, None) {
      | Ok(token) => {
        let wrapped: Box<dyn Subscriber<T>> =
          Box::new(ReleasingSubscriber { shared, registry: self.registry.clone(), token });
        self.inner.subscribe(Arc::from(wrapped));
      },
      | Err((_sh, _rel)) => {
        let sub: Box<dyn Subscription> = Box::new(NoopSubscription);
        subscriber.on_subscribe(Arc::from(sub));
        subscriber.on_error(StreamError::from_message("IllegalStateException: Materializer has been shut down"));
      },
    }
  }
}
