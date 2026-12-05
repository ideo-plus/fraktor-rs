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

//! The logger that prints log events to the process's standard output.

use std::io::Write;
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, StdOutLogger};

/// Prints each log event it receives to standard output.
///
/// Mirrors `org.apache.pekko.event.Logging.StandardOutLogger`, the logger
/// that prints before the configured loggers start and after they stop. It
/// prints in the format of [`StdOutLogger`], and as an [`EventSink`] it can
/// be the system's sink.
#[derive(Clone, Copy, Debug, Default)]
pub struct StandardOutLogger;

impl StdOutLogger for StandardOutLogger {
  fn println(&self, line: &str) {
    // A closed or full standard output drops the line, as Java's
    // `PrintStream` does without raising.
    writeln!(std::io::stdout().lock(), "{line}").unwrap_or(());
  }
}

impl EventSink for StandardOutLogger {
  fn publish(&self, event: &dyn LogEvent) {
    self.print(event);
  }

  fn into_any(self: Arc<Self>) -> Arc<dyn core::any::Any + Send + Sync> {
    self
  }
}
