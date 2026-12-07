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

//! The informational event.

use alloc::string::String;
use alloc::string::ToString;

use crate::kernel::actor::logging::empty_mdc;
use crate::kernel::actor::logging::event_origin::EventOrigin;
use crate::kernel::actor::logging::log_event::LogEvent;
use crate::kernel::actor::logging::log_level::LogLevel;
use crate::kernel::actor::logging::ActorLogClass;
use crate::kernel::actor::logging::LogMarker;
use crate::kernel::actor::logging::Mdc;

/// An informational event.
///
/// Mirrors `org.apache.pekko.event.Logging.Info`, the level a logger subscribes
/// to when it wants the informational events of the system as well. Pekko
/// keeps the message as an `Any`; the port keeps the rendered text, as the
/// other events of this milestone do.
#[derive(Clone)]
pub struct Info {
  origin: EventOrigin,
  log_source: String,
  log_class: i32,
  actor_log_class: Option<ActorLogClass>,
  message: String,
  marker: Option<LogMarker>,
  mdc: Mdc,
}

impl Info {
  /// Creates an informational event without a cause.
  ///
  /// Mirrors `Info(logSource, logClass, message = "")`.
  pub fn new(log_source: String, log_class: i32, message: &str) -> Self {
    Self {
      origin: EventOrigin::now(),
      log_source,
      log_class,
      actor_log_class: None,
      message: message.to_string(),
      marker: None,
      mdc: empty_mdc(),
    }
  }

  /// Returns this event carrying `marker`.
  ///
  /// Mirrors `Info3`, the event Pekko publishes for `info(marker, message)`.
  #[must_use]
  pub(crate) fn with_marker(mut self, marker: LogMarker) -> Self {
    self.marker = Some(marker);
    self
  }

  /// Returns the marker this event carries, if any.
  pub fn marker(&self) -> Option<&LogMarker> {
    self.marker.as_ref()
  }

  /// Returns the name of the marker this event carries, if any.
  pub fn marker_name(&self) -> Option<&str> {
    self.marker.as_ref().map(LogMarker::name)
  }

  /// Returns the value of the marker property named `key`, if any.
  ///
  /// A marker without properties, such as [`LogMarker::SECURITY`], returns
  /// `None` for every key.
  pub fn marker_property(&self, key: &str) -> Option<&str> {
    self.marker.as_ref().and_then(|marker| marker.property(key))
  }

  /// Attaches the publisher's diagnostic context and source actor type.
  #[must_use]
  pub(crate) fn with_diagnostics(mut self, mdc: Mdc, actor_log_class: Option<ActorLogClass>) -> Self {
    self.mdc = mdc;
    self.actor_log_class = actor_log_class;
    self
  }
}

impl LogEvent for Info {
  fn level(&self) -> LogLevel {
    LogLevel::Info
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
    None
  }

  fn marker(&self) -> Option<&LogMarker> {
    self.marker.as_ref()
  }
}
