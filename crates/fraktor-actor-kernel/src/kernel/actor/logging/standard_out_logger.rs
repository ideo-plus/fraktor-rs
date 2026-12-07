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

//! The logger that writes to the host's standard output without a mailbox.

use alloc::format;
use alloc::string::String;

use crate::kernel::actor::logging::{Error, LogEvent, LogLevel};
use crate::kernel::execution_host;

/// Writes log events to the host's standard output on the caller's thread.
///
/// Mirrors `Logging.StandardOutLogger.print` (`event/Logging.scala:1005-1148`):
/// the kernel prints here what reaches no logger actor, such as a report made
/// while another is being published, or a warning raised while the system is
/// still being created, before its loggers start.
pub(crate) struct StandardOutLogger;

impl StandardOutLogger {
  /// Prints `event` as one line.
  pub(crate) fn print(event: &dyn LogEvent) {
    execution_host::write_standard_out(&Self::line(event));
  }

  /// Formats `event` as Pekko's `StandardOutLogger` prints it, without the
  /// timestamp and the thread, which a log event of the port does not carry.
  /// A cause is printed as Pekko prints one without a stack trace.
  fn line(event: &dyn LogEvent) -> String {
    let level = match event.level() {
      | LogLevel::Error => "ERROR",
      | LogLevel::Warning => "WARN",
      | LogLevel::Info => "INFO",
      | LogLevel::Debug => "DEBUG",
      | LogLevel::Off => "OFF",
    };
    let line = format!("[{level}] [{}] {}", event.log_source(), event.message());
    let cause = event.cause_name().filter(|name| *name != Error::NO_CAUSE_NAME);
    match (cause, event.cause_message()) {
      | (Some(name), Some(message)) => format!("{line} ({name}: {message})"),
      | (Some(name), None) => format!("{line} ({name})"),
      | (None, _) => line,
    }
  }
}
