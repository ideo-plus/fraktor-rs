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

//! A message taken out of its envelope, which goes back when this is dropped.

use crate::internal::adapter::CarriedMessage;

/// A message lent out of a [`CarriedMessage`] to be compared without the
/// envelope's lock.
///
/// Dropping it puts the message back, on the normal path and when the
/// comparison panics, so a failed comparison never leaves the envelope
/// empty.
pub(crate) struct LentMessage<'a, T> {
  envelope: &'a CarriedMessage<T>,
  message: Option<T>,
}

impl<'a, T> LentMessage<'a, T> {
  /// Takes the message out of `envelope` until this is dropped.
  pub(crate) fn lend(envelope: &'a CarriedMessage<T>) -> Self {
    Self { envelope, message: envelope.take() }
  }

  /// Returns the message lent out, or `None` for an envelope that was empty.
  pub(crate) const fn message(&self) -> Option<&T> {
    self.message.as_ref()
  }
}

impl<T> Drop for LentMessage<'_, T> {
  fn drop(&mut self) {
    if let Some(message) = self.message.take() {
      self.envelope.put_back(Some(message));
    }
  }
}
