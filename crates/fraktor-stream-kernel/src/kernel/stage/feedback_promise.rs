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

//! The completing side of an [`AsyncFeedback`](super::AsyncFeedback) (`Promise[Done]`).

use core::task::Waker;

use super::AsyncFeedback;
use crate::kernel::{
  error::StreamError,
  sync::{Arc, LockCell},
};

pub(crate) struct FeedbackSlot {
  pub(crate) result: Option<Result<(), StreamError>>,
  pub(crate) waker: Option<Waker>,
}

/// Completes the feedback of one `invokeWithFeedback` once.
#[derive(Clone)]
pub(crate) struct FeedbackPromise {
  slot: Arc<LockCell<FeedbackSlot>>,
}

impl FeedbackPromise {
  pub(crate) fn new() -> Self {
    Self { slot: Arc::new(LockCell::new(FeedbackSlot { result: None, waker: None })) }
  }

  pub(crate) fn failed(error: StreamError) -> AsyncFeedback {
    let promise = Self::new();
    promise.complete(Err(error));
    promise.feedback()
  }

  pub(crate) fn feedback(&self) -> AsyncFeedback {
    AsyncFeedback::new(self.slot.clone())
  }

  pub(crate) fn same(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.slot, &other.slot)
  }

  /// Completes the feedback with `result` unless it is already complete (`tryComplete`).
  pub(crate) fn complete(&self, result: Result<(), StreamError>) {
    let mut fresh = Some(result);
    let waker = self.slot.with(|slot| {
      if slot.result.is_none() {
        slot.result = fresh.take();
        slot.waker.take()
      } else {
        None
      }
    });
    drop(fresh);
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}
