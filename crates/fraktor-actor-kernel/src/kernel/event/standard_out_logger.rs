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

//! The logger that prints log events to the standard output.

use alloc::{format, string::String};

use crate::kernel::{
  actor::logging::{Debug, Error, Info, LogEvent, LogLevel, Warning},
  actor_path::ActorPath,
  actor_ref::{next_actor_ref, ActorRef},
  execution_host,
  executor::FunctionBoundary,
  message::Message,
  sync::Arc,
};

#[cfg(test)]
#[path = "standard_out_logger_test.rs"]
mod tests;

/// The path of the logger, which belongs to no system.
const PATH: &str = "pekko://all-systems/StandardOutLogger";

/// The one reference of the logger, shared by every event stream.
static REFERENCE: spin::Once<ActorRef> = spin::Once::new();

/// Prints the log events it receives to the standard output of the execution
/// host.
///
/// Mirrors `org.apache.pekko.event.Logging.StandardOutLogger`
/// (`event/Logging.scala:1005-1148`): a reference outside every system, at
/// `pekko://all-systems/StandardOutLogger`, that prints each log event on the
/// spot. An event stream subscribes it while the system starts, before the
/// default loggers are started (`LoggingBus.startStdoutLogger`), and again
/// while they are stopped. A host without a standard output loses the lines.
pub(crate) struct StandardOutLogger;

impl StandardOutLogger {
  /// Returns the reference of the logger.
  pub(crate) fn actor_ref() -> ActorRef {
    REFERENCE
      .call_once(|| {
        let path = ActorPath::from_string(PATH).expect("the path of the standard out logger is valid");
        next_actor_ref(path, Arc::new(FunctionBoundary::new(Arc::new(Self::receive))))
      })
      .clone()
  }

  /// Prints `event`.
  ///
  /// Mirrors `StandardOutLogger.print`, without the timestamp and the thread,
  /// which a log event of the port does not carry. A cause is printed as
  /// Pekko prints one without a stack trace.
  pub(crate) fn print(event: &dyn LogEvent) {
    execution_host::write_standard_out(&Self::line(event));
  }

  fn receive(_sender: &ActorRef, message: Message) {
    if let Some(event) = Self::log_event(&message) {
      Self::print(event);
    }
  }

  fn log_event(message: &Message) -> Option<&dyn LogEvent> {
    if let Some(event) = message.downcast_ref::<Error>() {
      return Some(event);
    }
    if let Some(event) = message.downcast_ref::<Warning>() {
      return Some(event);
    }
    if let Some(event) = message.downcast_ref::<Info>() {
      return Some(event);
    }
    message.downcast_ref::<Debug>().map(|event| event as &dyn LogEvent)
  }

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
