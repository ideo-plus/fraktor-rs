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

//! Stream `Source` blueprint (`Source.single`, `Source.failed`, `Source.fromPublisher`,
//! `SourceSpec.scala:56-64`).

use alloc::{boxed::Box, vec::Vec};

use super::{RunnableGraph, Sink};
use crate::kernel::{
  boundary::{ActorOutputBoundary, Publisher, RetainedPublisher},
  error::StreamError,
  materializer::StreamMaterializer,
  sync::Arc,
};

type BuildPublisherFn<Out> = Box<dyn FnOnce(&StreamMaterializer) -> Arc<dyn Publisher<Out>>>;

/// A stream producer blueprint emitting elements of type `Out`.
pub struct Source<Out> {
  build: BuildPublisherFn<Out>,
}

impl<Out: Send + 'static> Source<Out> {
  /// Emits exactly one `element` upon demand and then completes (`Source.single`,
  /// `SourceSpec.scala:56-64`).
  #[must_use]
  pub fn single(element: Out) -> Self {
    Self {
      build: Box::new(|mat| {
        let boundary = ActorOutputBoundary::new();
        boundary.offer_upstream(element);
        boundary.complete_upstream();
        let (registry, token) = mat.retain(boundary.clone());
        boundary.set_retention(registry, token);
        let publisher: Arc<dyn Publisher<Out>> = boundary;
        publisher
      }),
    }
  }

  /// Emits each element of `elements` in order upon demand and then completes.
  #[must_use]
  pub fn from_vec(elements: Vec<Out>) -> Self {
    Self {
      build: Box::new(|mat| {
        let boundary = ActorOutputBoundary::new();
        for element in elements {
          boundary.offer_upstream(element);
        }
        boundary.complete_upstream();
        let (registry, token) = mat.retain(boundary.clone());
        boundary.set_retention(registry, token);
        let publisher: Arc<dyn Publisher<Out>> = boundary;
        publisher
      }),
    }
  }

  /// Emits `elements` and then fails with `error`.
  #[must_use]
  pub fn from_vec_then_fail(elements: Vec<Out>, error: StreamError) -> Self {
    Self {
      build: Box::new(|mat| {
        let boundary = ActorOutputBoundary::new();
        for element in elements {
          boundary.offer_upstream(element);
        }
        boundary.fail_after_pending_elements(error);
        let (registry, token) = mat.retain(boundary.clone());
        boundary.set_retention(registry, token);
        let publisher: Arc<dyn Publisher<Out>> = boundary;
        publisher
      }),
    }
  }

  /// Fails immediately with `error` (`Source.failed`).
  #[must_use]
  pub fn failed(error: StreamError) -> Self {
    Self {
      build: Box::new(|mat| {
        let boundary = ActorOutputBoundary::new();
        boundary.fail_upstream(error);
        let (registry, token) = mat.retain(boundary.clone());
        boundary.set_retention(registry, token);
        let publisher: Arc<dyn Publisher<Out>> = boundary;
        publisher
      }),
    }
  }

  /// Adapts an existing [`Publisher`] into a `Source` (`Source.fromPublisher`).
  #[must_use]
  pub fn from_publisher(publisher: Arc<dyn Publisher<Out>>) -> Self {
    Self {
      build: Box::new(move |mat| {
        let holder: Box<dyn core::any::Any + Send + Sync> = Box::new(publisher.clone());
        let (registry, token) = mat.retain(Arc::from(holder));
        let wrapped: Box<dyn Publisher<Out>> = Box::new(RetainedPublisher::new(publisher, registry, token));
        Arc::from(wrapped)
      }),
    }
  }

  /// Connects this `Source` to `sink`, returning a [`RunnableGraph`].
  #[must_use]
  pub fn to_mat<Mat: 'static>(self, sink: Sink<Out, Mat>) -> RunnableGraph<Mat> {
    RunnableGraph::new(move |materializer| {
      let publisher = (self.build)(materializer);
      sink.materialize(publisher, materializer)
    })
  }

  /// Connects this `Source` to `sink` and immediately materializes it (`Source.runWith`).
  #[must_use]
  pub fn run_with<Mat: 'static>(self, sink: Sink<Out, Mat>, materializer: &StreamMaterializer) -> Mat {
    self.to_mat(sink).run(materializer)
  }
}
