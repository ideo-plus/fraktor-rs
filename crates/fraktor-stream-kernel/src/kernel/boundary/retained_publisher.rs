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

//! `RetainedPublisher` keeping `Source::from_publisher` boundaries alive until termination/cancel.

use alloc::boxed::Box;
use core::any::Any;

use super::{Publisher, Subscriber, Subscription};
use crate::kernel::{
  error::StreamError,
  materializer::RetainedRegistry,
  sync::{Arc, LockCell, Weak},
};

struct ReleasingSubscription {
  inner: Arc<dyn Subscription>,
  registry: Weak<RetainedRegistry>,
  token: u64,
}

impl Subscription for ReleasingSubscription {
  fn request(&self, n: i64) {
    self.inner.request(n);
  }

  fn cancel(&self) {
    self.inner.cancel();
    if let Some(reg) = self.registry.upgrade() {
      reg.release(self.token);
    }
  }
}

struct ReleasingSubscriber<T> {
  inner: Arc<dyn Subscriber<T>>,
  registry: Weak<RetainedRegistry>,
  token: u64,
}

impl<T: Send + 'static> Subscriber<T> for ReleasingSubscriber<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
    let wrapped: Box<dyn Subscription> =
      Box::new(ReleasingSubscription { inner: subscription, registry: self.registry.clone(), token: self.token });
    self.inner.on_subscribe(Arc::from(wrapped));
  }

  fn on_next(&self, element: T) {
    self.inner.on_next(element);
  }

  fn on_error(&self, error: StreamError) {
    self.inner.on_error(error);
    if let Some(reg) = self.registry.upgrade() {
      reg.release(self.token);
    }
  }

  fn on_complete(&self) {
    self.inner.on_complete();
    if let Some(reg) = self.registry.upgrade() {
      reg.release(self.token);
    }
  }
}

/// Adapts an external [`Publisher`] so each subscription owns its own retention token in
/// [`StreamMaterializer`](crate::kernel::materializer::StreamMaterializer), ensuring a rejected
/// second subscriber cannot release an accepted subscriber's boundary.
pub(crate) struct RetainedPublisher<T> {
  inner: Arc<dyn Publisher<T>>,
  registry: Weak<RetainedRegistry>,
  initial_token: LockCell<Option<u64>>,
}

impl<T: Send + 'static> RetainedPublisher<T> {
  /// Wraps `inner` with the retention `registry` and initial `token`.
  #[must_use]
  pub(crate) fn new(inner: Arc<dyn Publisher<T>>, registry: Weak<RetainedRegistry>, token: u64) -> Self {
    Self { inner, registry, initial_token: LockCell::new(Some(token)) }
  }
}

impl<T: Send + 'static> Publisher<T> for RetainedPublisher<T> {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<T>>) {
    let token = if let Some(first_token) = self.initial_token.with(Option::take) {
      first_token
    } else if let Some(reg) = self.registry.upgrade() {
      let holder: Box<dyn Any + Send + Sync> = Box::new(self.inner.clone());
      reg.retain(Arc::from(holder))
    } else {
      0
    };
    let wrapped: Box<dyn Subscriber<T>> =
      Box::new(ReleasingSubscriber { inner: subscriber, registry: self.registry.clone(), token });
    self.inner.subscribe(Arc::from(wrapped));
  }
}
