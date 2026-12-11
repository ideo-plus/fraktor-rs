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

//! The feedback of `invokeWithFeedback` (`Future[Done]`).

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use super::feedback_promise::FeedbackSlot;
use crate::kernel::{
  error::StreamError,
  sync::{Arc, LockCell},
};

/// Completes when the stage has handled the event, or fails with the handler's error or with a
/// [`StreamDetachedError`](super::StreamDetachedError) when the stage stopped first.
pub struct AsyncFeedback {
  slot: Arc<LockCell<FeedbackSlot>>,
}

impl AsyncFeedback {
  pub(crate) const fn new(slot: Arc<LockCell<FeedbackSlot>>) -> Self {
    Self { slot }
  }

  /// Returns the outcome if the feedback is complete (`Future.value`).
  #[must_use]
  pub fn value(&self) -> Option<Result<(), StreamError>> {
    self.slot.with(|slot| slot.result.clone())
  }
}

impl Future for AsyncFeedback {
  type Output = Result<(), StreamError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let waker = cx.waker().clone();
    let (ready, previous) = self.slot.with(|slot| match &slot.result {
      | Some(result) => (Some(result.clone()), None),
      | None => (None, slot.waker.replace(waker)),
    });
    drop(previous);
    ready.map_or(Poll::Pending, Poll::Ready)
  }
}
