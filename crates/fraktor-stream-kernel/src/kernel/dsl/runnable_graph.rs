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

//! Closed stream graph ready for materialization (`RunnableGraph`).

use alloc::boxed::Box;

use crate::kernel::materializer::StreamMaterializer;

/// A closed stream blueprint that produces `Mat` when run with a [`StreamMaterializer`].
pub struct RunnableGraph<Mat> {
  runner: Box<dyn FnOnce(&StreamMaterializer) -> Mat>,
}

impl<Mat> RunnableGraph<Mat> {
  /// Wraps a materialization closure into a `RunnableGraph`.
  #[must_use]
  pub fn new(runner: impl FnOnce(&StreamMaterializer) -> Mat + 'static) -> Self {
    Self { runner: Box::new(runner) }
  }

  /// Materializes and runs this graph, returning its materialized value `Mat`.
  #[must_use]
  pub fn run(self, materializer: &StreamMaterializer) -> Mat {
    (self.runner)(materializer)
  }
}
