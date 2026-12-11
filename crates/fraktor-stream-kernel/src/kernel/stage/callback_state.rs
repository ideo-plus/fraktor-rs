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

//! The state of one async callback behind its lock (`ConcurrentAsyncCallback`'s atomic state).

use alloc::{collections::VecDeque, vec::Vec};

use fraktor_stream_kernel_domain::async_slots::AsyncCallbackPhase;

use super::{AsyncBinding, FeedbackPromise};

/// The phase, where the started stage takes its events, the events waiting for `onStart`, and
/// the feedbacks not yet completed (`asyncCallbacksInProgress`).
pub(crate) struct CallbackState<T> {
  pub(crate) phase: AsyncCallbackPhase,
  pub(crate) binding: Option<AsyncBinding>,
  pub(crate) before_start: VecDeque<(T, Option<FeedbackPromise>)>,
  pub(crate) in_progress: Vec<FeedbackPromise>,
}

impl<T> CallbackState<T> {
  pub(crate) const fn new() -> Self {
    Self { phase: AsyncCallbackPhase::PreStart, binding: None, before_start: VecDeque::new(), in_progress: Vec::new() }
  }

  pub(crate) fn track(&mut self, promise: Option<&FeedbackPromise>) {
    if let Some(promise) = promise {
      self.in_progress.push(promise.clone());
    }
  }

  pub(crate) fn forget(&mut self, promise: &FeedbackPromise) {
    self.in_progress.retain(|tracked| !tracked.same(promise));
  }
}
