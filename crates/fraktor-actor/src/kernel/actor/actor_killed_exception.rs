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

//! The failure an actor raises when it receives `Kill`.

use alloc::string::String;
use core::fmt;

/// The failure of an actor that received [`Kill`](super::Kill).
///
/// Mirrors `org.apache.pekko.actor.ActorKilledException`, the exception
/// `ActorCell` throws for a `Kill` message, carrying the message `Kill`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ActorKilledException {
  message: String,
}

impl ActorKilledException {
  /// Creates the exception with `message`.
  ///
  /// Pekko keeps this constructor `private[pekko]` (`Actor.scala:177`), so the
  /// crate keeps it off the public surface; only the crate's tests build the
  /// value, and the port names the class through `type_name` instead.
  #[cfg_attr(
    not(test),
    expect(
      dead_code,
      reason = "only the crate's tests build ActorKilledException; the port names the class through type_name"
    )
  )]
  pub(crate) fn new(message: &str) -> Self {
    Self { message: String::from(message) }
  }

  /// Returns the description of the failure.
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for ActorKilledException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl core::error::Error for ActorKilledException {}
