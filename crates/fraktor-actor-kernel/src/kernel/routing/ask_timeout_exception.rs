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

use alloc::string::String;
use core::{error::Error, fmt};

/// Failure of a routee's ask when its deadline expires or its actor has already stopped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AskTimeoutException {
  message: String,
}

impl AskTimeoutException {
  /// Creates the error with `message`.
  pub fn new(message: impl Into<String>) -> Self {
    Self { message: message.into() }
  }

  /// Returns the detail of the ask failure.
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for AskTimeoutException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl Error for AskTimeoutException {}
