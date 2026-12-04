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

//! Blocking the calling thread on a future of `tokio::sync` until a deadline.

use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::sync::Arc;
use std::task::Wake;
use std::thread::{self, Thread};
use std::time::Instant;

#[cfg(test)]
#[path = "wait_test.rs"]
mod tests;

/// Wakes the thread that polls the future by unparking it.
struct Unparker(Thread);

impl Wake for Unparker {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.unpark();
  }
}

/// Polls `future` on the calling thread, parking it between polls, until the
/// future completes or `deadline` passes. Returns `None` at the deadline.
///
/// It needs no runtime: the future is woken by whoever completes it, and a
/// spurious unpark only polls it once more.
pub(crate) fn block_until<F: Future>(future: F, deadline: Instant) -> Option<F::Output> {
  let mut future = pin!(future);
  let waker = Waker::from(Arc::new(Unparker(thread::current())));
  let mut context = Context::from_waker(&waker);
  loop {
    if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
      return Some(output);
    }
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
      return None;
    }
    thread::park_timeout(left);
  }
}
