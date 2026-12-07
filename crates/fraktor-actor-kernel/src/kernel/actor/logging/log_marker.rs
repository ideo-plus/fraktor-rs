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

//! The marker that a log event may carry.

use alloc::{
  borrow::Cow,
  collections::BTreeMap,
  string::{String, ToString},
};

#[cfg(test)]
#[path = "log_marker_test.rs"]
mod tests;

/// A marker attached to a log event: a name and properties.
///
/// Mirrors `org.apache.pekko.event.LogMarker(name, properties)`
/// (`event/Logging.scala:1700-1743`). Pekko keeps the properties as
/// `Map[String, Any]` and a logger renders each value with `String.valueOf`
/// (`Slf4jLogger.withMdc`); the port keeps the rendered text.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LogMarker {
  name: Cow<'static, str>,
  properties: BTreeMap<String, String>,
}

impl LogMarker {
  /// The marker Pekko publishes as `LogMarker.Security`: the name
  /// `SECURITY` and no properties.
  pub const SECURITY: LogMarker = LogMarker { name: Cow::Borrowed("SECURITY"), properties: BTreeMap::new() };

  /// Creates a marker named `name` without properties.
  ///
  /// Mirrors `LogMarker(name)`.
  pub fn new(name: impl Into<Cow<'static, str>>) -> Self {
    Self { name: name.into(), properties: BTreeMap::new() }
  }

  /// Returns this marker with the property `key` set to `value`.
  ///
  /// Mirrors the `properties` of `LogMarker(name, properties)`.
  #[must_use]
  pub fn with_property(mut self, key: &str, value: impl ToString) -> Self {
    self.properties.insert(key.to_string(), value.to_string());
    self
  }

  /// Returns the name the marker reports.
  ///
  /// Mirrors `LogMarker.name`.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns the value of the property named `key`, if the marker has one.
  pub fn property(&self, key: &str) -> Option<&str> {
    self.properties.get(key).map(String::as_str)
  }

  /// Returns the properties, ordered by key.
  ///
  /// Mirrors `LogMarker.properties`.
  pub fn properties(&self) -> impl Iterator<Item = (&str, &str)> {
    self.properties.iter().map(|(key, value)| (key.as_str(), value.as_str()))
  }
}
