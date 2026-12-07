// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The props of a typed actor.

use alloc::string::String;

use crate::props::MailboxSelector;

/// The choices about the deployment of a typed actor.
///
/// Mirrors `org.apache.pekko.actor.typed.Props` (`Props.scala:26-130`).
/// Pekko chains one selector after another and reads the first of each
/// kind; the port keeps the last selector given of each kind, which is the
/// one Pekko reads first. Only the mailbox is chosen so far.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Props {
  mailbox: Option<MailboxSelector>,
}

impl Props {
  /// Returns props that choose nothing, so every choice is the default.
  ///
  /// Mirrors `Props.empty`.
  pub fn empty() -> Self {
    Self::default()
  }

  /// Returns these props with the mailbox chosen by `selector`.
  ///
  /// Generalizes `Props.withMailboxFromConfig(path)`, which is
  /// `with_mailbox(MailboxSelector::from_config(path))`.
  pub fn with_mailbox(mut self, selector: MailboxSelector) -> Self {
    self.mailbox = Some(selector);
    self
  }

  /// Returns these props with the mailbox configured under `path`.
  ///
  /// Mirrors `Props.withMailboxFromConfig(path)`.
  pub fn with_mailbox_from_config(self, path: impl Into<String>) -> Self {
    self.with_mailbox(MailboxSelector::from_config(path))
  }

  /// Returns the chosen mailbox, or `None` when the default is kept.
  pub fn mailbox(&self) -> Option<&MailboxSelector> {
    self.mailbox.as_ref()
  }
}

impl From<MailboxSelector> for Props {
  fn from(selector: MailboxSelector) -> Self {
    Self::empty().with_mailbox(selector)
  }
}
