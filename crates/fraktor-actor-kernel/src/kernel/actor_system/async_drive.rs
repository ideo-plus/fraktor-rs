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

use core::future::{poll_fn, Future};
use core::pin::{pin, Pin};
use core::task::Poll;

use fraktor_actor_port::AsyncWakeSignal;
use portable_atomic::{AtomicBool, Ordering};

use super::{ActorSystem, TerminationFailure};
use crate::kernel::actor::Terminated;
use crate::kernel::sync::Arc;

/// Requests shutdown of a system driven by [`ActorSystem::drive_async`].
pub struct DriveControl<S> {
  work: Arc<S>,
  shutdown_requested: AtomicBool,
}

impl<S: AsyncWakeSignal> DriveControl<S> {
  /// Uses the same work signal the system's boundary supplies.
  pub fn new(work: Arc<S>) -> Self {
    Self { work, shutdown_requested: AtomicBool::new(false) }
  }

  /// Asks the driver to start termination on its next turn.
  pub fn request_shutdown(&self) {
    if !self.shutdown_requested.swap(true, Ordering::AcqRel) {
      self.work.notify();
    }
  }
}

impl ActorSystem {
  /// Owns and drives this system until it terminates.
  ///
  /// The driver steps the system, then yields to other tasks. While idle it
  /// waits on the boundary's work signal and the earliest timer deadline.
  /// The caller supplies that signal through `control`. A shutdown request
  /// starts termination and the driver continues until the system is done.
  ///
  /// # Errors
  ///
  /// Returns the cause of a root guardian failure, like [`Self::when_terminated`].
  pub async fn drive_async<S: AsyncWakeSignal>(
    mut self,
    control: Arc<DriveControl<S>>,
  ) -> Result<Terminated, TerminationFailure> {
    let mut terminated = self.when_terminated();
    let mut stopping = false;
    loop {
      if !stopping && control.shutdown_requested.load(Ordering::Acquire) {
        self.terminate();
        stopping = true;
      }
      if let Some(outcome) = terminated.result() {
        return outcome;
      }
      if self.run_one() {
        yield_turn().await;
        continue;
      }
      let mut wait = pin!(control.work.wait_async(self.next_async_wait()));
      if let Some(outcome) = poll_fn(|context| match Pin::new(&mut terminated).poll(context) {
        | Poll::Ready(outcome) => Poll::Ready(Some(outcome)),
        | Poll::Pending => wait.as_mut().poll(context).map(|()| None),
      })
      .await
      {
        return outcome;
      }
    }
  }
}

async fn yield_turn() {
  let mut yielded = false;
  poll_fn(|context| {
    if yielded {
      Poll::Ready(())
    } else {
      yielded = true;
      context.waker().wake_by_ref();
      Poll::Pending
    }
  })
  .await;
}
