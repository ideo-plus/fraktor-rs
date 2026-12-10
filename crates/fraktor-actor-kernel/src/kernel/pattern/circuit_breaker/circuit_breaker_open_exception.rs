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

//! The failure of a call that a circuit breaker refused.

use alloc::string::String;
use core::error::Error;
use core::fmt;
use core::time::Duration;

/// The failure of a call made while the breaker is open, or while a half-open
/// breaker already lets its probe through.
///
/// Mirrors `org.apache.pekko.pattern.CircuitBreakerOpenException`
/// (`CircuitBreaker.scala:1084-1088`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CircuitBreakerOpenException {
  remaining_duration: Duration,
  message: String,
}

impl CircuitBreakerOpenException {
  /// The message Pekko gives the exception by default.
  pub const DEFAULT_MESSAGE: &'static str = "Circuit Breaker is open; calls are failing fast";

  /// Creates the failure with the time left before the breaker lets a probe through.
  #[must_use]
  pub fn new(remaining_duration: Duration) -> Self {
    Self::with_message(remaining_duration, Self::DEFAULT_MESSAGE)
  }

  /// Creates the failure with `message`.
  #[must_use]
  pub fn with_message(remaining_duration: Duration, message: impl Into<String>) -> Self {
    Self { remaining_duration, message: message.into() }
  }

  /// Returns the time left before the breaker lets a probe through. A
  /// half-open breaker reports zero.
  #[must_use]
  pub const fn remaining_duration(&self) -> Duration {
    self.remaining_duration
  }

  /// Returns the message.
  #[must_use]
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for CircuitBreakerOpenException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl Error for CircuitBreakerOpenException {}
