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

//! What reaches a context pipeline: an upstream element, upstream completion or failure.

use crate::kernel::error::StreamError;

/// One upstream signal fed through the operators of a [`FlowWithContext`](super::FlowWithContext).
pub(crate) enum ContextSignal<I> {
  /// An element pushed by upstream.
  Element(I),
  /// Upstream completed: buffered pairs are flushed.
  Finish,
  /// Upstream failed: the error passes through every `mapError` on the way.
  Failure(StreamError),
}
