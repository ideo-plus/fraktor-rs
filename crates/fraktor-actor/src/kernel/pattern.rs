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

//! Future delivery and retry patterns for actors.
//!
//! Mirrors `org.apache.pekko.pattern.PipeToSupport` and
//! `org.apache.pekko.pattern.RetrySupport` for Rust futures.

use core::any::Any;
use core::error::Error;
use core::future::{ready, Future};
use core::num::NonZeroUsize;

use crate::kernel::actor::{ActorSelection, Status};
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::message::Message;

#[cfg(test)]
mod retry_mbt_test;

/// Awaits `future` and sends its value or a [`Status::failure`] to `recipient`.
///
/// Pass the system's dead letters as `sender` when there is no reply address.
/// This future completes once the send returns.
pub async fn pipe_to<T, E>(future: impl Future<Output = Result<T, E>>, recipient: &ActorRef, sender: ActorRef)
where
  T: Any + Send + Sync,
  E: Error + Send + Sync + 'static,
{
  recipient.send_message(pipe_message(future.await), sender);
}

/// Awaits `future` and sends its value or a [`Status::failure`] to a selection.
///
/// The selection resolves when the result is ready. Pass the system's dead
/// letters as `sender` when there is no reply address.
pub async fn pipe_to_selection<T, E>(
  future: impl Future<Output = Result<T, E>>,
  recipient: &ActorSelection,
  sender: ActorRef,
) where
  T: Any + Send + Sync,
  E: Error + Send + Sync + 'static,
{
  recipient.send_message(pipe_message(future.await), sender);
}

fn pipe_message<T, E>(result: Result<T, E>) -> Message
where
  T: Any + Send + Sync,
  E: Error + Send + Sync + 'static,
{
  match result {
    | Ok(value) => Message::new(value),
    | Err(cause) => Message::new(Status::failure(cause)),
  }
}

/// Runs an attempt and retries failures immediately up to `additional_attempts` times.
///
/// The first attempt starts on the first poll. Both errors from the attempt
/// factory and failed attempt futures count as failures.
pub async fn retry<T, E, F>(attempt: impl FnMut() -> Result<F, E>, additional_attempts: usize) -> Result<T, E>
where
  F: Future<Output = Result<T, E>>,
{
  retry_with(attempt, additional_attempts, Result::is_err, |_| ready(())).await
}

/// Runs an attempt, then waits and retries when `should_retry` accepts the result.
///
/// The first attempt starts on the first poll. Each factory error counts as an
/// attempt result. While the budget allows another attempt, the predicate can
/// retry an `Ok` value or an `Err` cause. When the predicate declines or the
/// budget is exhausted, the future returns the latest result.
///
/// The wait callback receives the retry number starting at one. The next
/// attempt starts after its wait future completes. Return [`ready(())`](ready)
/// for immediate retries. Dropping the retry drops the active attempt or wait.
pub async fn retry_with<T, E, F, W>(
  mut attempt: impl FnMut() -> Result<F, E>,
  additional_attempts: usize,
  mut should_retry: impl FnMut(&Result<T, E>) -> bool,
  mut wait_before_retry: impl FnMut(NonZeroUsize) -> W,
) -> Result<T, E>
where
  F: Future<Output = Result<T, E>>,
  W: Future<Output = ()>,
{
  let mut retry_numbers = (1..=additional_attempts).filter_map(NonZeroUsize::new);
  loop {
    let number = {
      let result = match attempt() {
        | Ok(future) => future.await,
        | Err(cause) => Err(cause),
      };
      match retry_numbers.next() {
        | Some(number) if should_retry(&result) => number,
        | _ => return result,
      }
    };
    wait_before_retry(number).await;
  }
}
