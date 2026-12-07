// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Severity levels for typed actor logging.

/// The severity of a typed actor log event.
///
/// Mirrors `org.slf4j.event.Level`, which `ActorContext.log` and
/// `CapturedLogEvent` use.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LogLevel {
  /// Error severity (`Level.ERROR`).
  Error,
  /// Warning severity (`Level.WARN`).
  Warn,
  /// Informational severity (`Level.INFO`).
  Info,
  /// Debug severity (`Level.DEBUG`).
  Debug,
  /// Trace severity (`Level.TRACE`).
  Trace,
}
