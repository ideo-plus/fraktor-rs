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

use crate::kernel::sync::Arc;

/// Failure of an ask when its deadline expires or its recipient has already
/// been terminated.
///
/// Mirrors `org.apache.pekko.pattern.AskTimeoutException` with the messages
/// `AskSupport.scala` builds for an ask: the timeout of a `PromiseActorRef`
/// (L712-737) and `recipientTerminatedException` (L311-318). An ask names no
/// sender, so those messages never carry the original's ` was sent by [...]`.
#[cfg(feature = "blocking-api")]
use alloc::format;
#[cfg(feature = "blocking-api")]
use core::time::Duration;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AskTimeoutException {
  /// Shared, so that each read of a timed-out ask copies no text under the
  /// ask's lock.
  message: Arc<String>,
}

impl AskTimeoutException {
  /// Creates the error with `message`.
  pub fn new(message: impl Into<String>) -> Self {
    Self { message: Arc::new(message.into()) }
  }

  /// The failure of an ask to `target` with a message of type
  /// `message_type` that got no reply within `timeout`.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn timed_out(target: &dyn fmt::Display, timeout: Duration, message_type: &str) -> Self {
    Self {
      message: Arc::new(format!(
        "Ask timed out on [{target}] after [{} ms]. Message of type [{message_type}]. A typical reason for `AskTimeoutException` is that the recipient actor didn't send a reply.",
        timeout.as_millis()
      )),
    }
  }

  /// The failure of an ask to `target`, which had already been terminated.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn recipient_terminated(target: &dyn fmt::Display, message_type: &str) -> Self {
    Self {
      message: Arc::new(format!("Recipient [{target}] had already been terminated. Message of type [{message_type}].")),
    }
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
