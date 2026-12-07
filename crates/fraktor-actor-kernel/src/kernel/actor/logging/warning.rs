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

//! The warning event.

use alloc::format;
use alloc::string::String;
use alloc::string::ToString;
use core::any::TypeId;
use core::fmt;

use crate::kernel::actor::logging::empty_mdc;
use crate::kernel::actor::logging::event_origin::EventOrigin;
use crate::kernel::actor::logging::log_event::LogEvent;
use crate::kernel::actor::logging::log_level::LogLevel;
use crate::kernel::actor::logging::ActorLogClass;
use crate::kernel::actor::logging::Mdc;

/// A warning event.
///
/// Mirrors `org.apache.pekko.event.Logging.Warning` together with `Warning4`,
/// the subclass that carries a cause. Pekko keeps the cause as a `Throwable`;
/// the port keeps its name and its type, as [`Error`](super::Error) does.
#[derive(Clone)]
pub struct Warning {
  origin: EventOrigin,
  cause: Option<String>,
  cause_type_id: Option<TypeId>,
  log_source: String,
  log_class: i32,
  actor_log_class: Option<ActorLogClass>,
  message: String,
  mdc: Mdc,
}

impl Warning {
  /// Creates a warning event without a cause.
  ///
  /// Mirrors `Warning(logSource, logClass, message)`.
  #[must_use]
  pub fn new(log_source: String, log_class: i32, message: &str) -> Self {
    Self {
      origin: EventOrigin::now(),
      cause: None,
      cause_type_id: None,
      log_source,
      log_class,
      actor_log_class: None,
      message: message.to_string(),
      mdc: empty_mdc(),
    }
  }

  /// Creates a warning event whose cause is `cause` and whose diagnostic
  /// context is `mdc`.
  ///
  /// Mirrors `Warning4(logSource, logClass, message, mdc, marker, cause)`, which
  /// Pekko also exposes as `Warning(logSource, logClass, message, mdc)` when the
  /// cause is the last argument a test passes. The type of the cause is kept,
  /// so a filter can compare it as Pekko compares the cause's class.
  pub fn with_cause<C>(cause: C, log_source: String, log_class: i32, message: &str, mdc: Mdc) -> Self
  where
    C: fmt::Debug + 'static,
  {
    Self {
      origin: EventOrigin::now(),
      cause: Some(format!("{:?}", cause)),
      cause_type_id: Some(TypeId::of::<C>()),
      log_source,
      log_class,
      actor_log_class: None,
      message: message.to_string(),
      mdc,
    }
  }

  /// Attaches the publisher's diagnostic context and source actor type.
  #[must_use]
  pub(crate) fn with_diagnostics(mut self, mdc: Mdc, actor_log_class: Option<ActorLogClass>) -> Self {
    self.mdc = mdc;
    self.actor_log_class = actor_log_class;
    self
  }
}

impl LogEvent for Warning {
  fn level(&self) -> LogLevel {
    LogLevel::Warning
  }

  fn log_source(&self) -> &str {
    &self.log_source
  }

  fn log_class(&self) -> i32 {
    self.log_class
  }

  fn actor_log_class(&self) -> Option<ActorLogClass> {
    self.actor_log_class
  }

  fn message(&self) -> &str {
    &self.message
  }

  fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  fn timestamp(&self) -> Option<i64> {
    self.origin.timestamp()
  }

  fn thread_name(&self) -> Option<&str> {
    self.origin.thread_name()
  }

  fn cause_name(&self) -> Option<&str> {
    self.cause.as_deref()
  }

  fn cause_type_id(&self) -> Option<TypeId> {
    self.cause_type_id
  }
}
