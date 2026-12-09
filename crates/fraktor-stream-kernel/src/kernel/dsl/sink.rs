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

//! Stream `Sink` blueprint (`Sink.asPublisher`, `Sink.fromSubscriber`).

use alloc::boxed::Box;

use crate::kernel::{
  boundary::{Publisher, Subscriber, VirtualPublisher},
  materializer::StreamMaterializer,
  sync::Arc,
};

type AttachFn<In, Mat> = Box<dyn FnOnce(Arc<dyn Publisher<In>>, &StreamMaterializer) -> Mat>;

/// A stream consumer blueprint consuming elements of type `In` and materializing `Mat`.
pub struct Sink<In, Mat> {
  attach: AttachFn<In, Mat>,
}

impl<In: Send + 'static> Sink<In, Arc<VirtualPublisher<In>>> {
  /// Materializes a [`VirtualPublisher`] (`Sink.asPublisher(fanout = false)`,
  /// `Sinks.scala:88-109`).
  ///
  /// # Panics
  /// Panics if `fanout` is `true` (fanout publisher is deferred beyond Stage 1).
  #[must_use]
  pub fn as_publisher(fanout: bool) -> Self {
    assert!(!fanout, "Sink::as_publisher(fanout = true) is not in Stage 1 scope");
    Self {
      attach: Box::new(|upstream, _mat| {
        let vp = Arc::new(VirtualPublisher::new());
        vp.register_publisher(upstream);
        vp
      }),
    }
  }
}

impl<In: Send + 'static> Sink<In, ()> {
  /// Attaches an existing [`Subscriber`] directly to the upstream [`Publisher`]
  /// (`Sink.fromSubscriber`).
  #[must_use]
  pub fn from_subscriber(subscriber: Arc<dyn Subscriber<In>>) -> Self {
    Self {
      attach: Box::new(|upstream, _mat| {
        upstream.subscribe(subscriber);
      }),
    }
  }
}

impl<In, Mat> Sink<In, Mat> {
  /// Creates a custom `Sink` from a materialization closure (used by `TestSink`).
  #[must_use]
  pub fn from_materializer(attach: impl FnOnce(Arc<dyn Publisher<In>>, &StreamMaterializer) -> Mat + 'static) -> Self {
    Self { attach: Box::new(attach) }
  }

  /// Attaches `upstream` to this sink and returns the materialized value `Mat`.
  pub(crate) fn materialize(self, upstream: Arc<dyn Publisher<In>>, materializer: &StreamMaterializer) -> Mat {
    (self.attach)(upstream, materializer)
  }
}
