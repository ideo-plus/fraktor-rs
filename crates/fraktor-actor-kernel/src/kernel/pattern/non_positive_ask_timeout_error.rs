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

//! The failure of an ask whose timeout is not positive.

use alloc::format;
use alloc::string::String;
use core::fmt;

/// The failure of an ask with a zero timeout, which is not sent.
///
/// Mirrors the `IllegalArgumentException` of Pekko's
/// `AskableActorRef.negativeTimeoutException` (`AskSupport.scala` L298-305),
/// which `AskableActorRef` and `AskableActorSelection` fail with instead of
/// sending the question. An ask names no sender, so the message never carries
/// the original's ` was sent by [...]`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct NonPositiveAskTimeoutError {
  message: String,
}

impl NonPositiveAskTimeoutError {
  /// The failure of an ask to `recipient` with a message of type
  /// `message_type`.
  pub(crate) fn new(recipient: &dyn fmt::Display, message_type: &str) -> Self {
    Self {
      message: format!(
        "Timeout length must be positive, question not sent to [{recipient}]. Message of type [{message_type}]."
      ),
    }
  }

  /// Returns the description of the failure.
  #[must_use]
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for NonPositiveAskTimeoutError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl core::error::Error for NonPositiveAskTimeoutError {}
