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

//! A circuit breaker setting out of range.

use core::error::Error;
use core::fmt;

/// A setting that `org.apache.pekko.pattern.CircuitBreaker` rejects with its
/// `require` checks (`CircuitBreaker.scala:145-146`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CircuitBreakerSettingsError {
  /// The exponential backoff factor is below 1.0 (or not a number).
  BackoffFactorBelowOne,
  /// The random factor is outside 0.0 to 1.0 (or not a number).
  RandomFactorOutOfRange,
}

impl fmt::Display for CircuitBreakerSettingsError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(match self {
      | Self::BackoffFactorBelowOne => "requirement failed: exponentialBackoffFactor must be >= 1.0",
      | Self::RandomFactorOutOfRange => "requirement failed: randomFactor must be between 0.0 and 1.0",
    })
  }
}

impl Error for CircuitBreakerSettingsError {}
