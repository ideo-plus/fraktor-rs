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

//! The guarded report of a dispatch failure to the event stream.

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;

use crate::kernel::actor::logging::{Error, LogEvent, LogLevel};
use crate::kernel::event::EventStream;
use crate::kernel::execution_host;

#[cfg(test)]
#[path = "dispatch_failure_reporting_test.rs"]
mod tests;

/// The value that names no execution context, under the contract of
/// `ExecutionHost::context_id` and `ShardBoundary::reentry_context_id`.
const NO_CONTEXT: usize = usize::MAX;

/// The execution contexts publishing a report right now.
static REPORTING: spin::Mutex<Vec<usize>> = spin::Mutex::new(Vec::new());

/// Reports dispatch failures without re-entering dispatch.
///
/// Mirrors `org.apache.pekko.dispatch.DispatchFailureReporting`
/// (`AbstractDispatcher.scala`, Pekko v2.0.0). Publishing a report hands it
/// to the event stream's subscribers, whose delivery can fail and report
/// again on the same call stack. The outermost report of a context goes to
/// the event stream; a report made while that publish is still in flight
/// goes to the standard output, which has no mailbox and so cannot re-enter
/// dispatch (apache/pekko#3613).
///
/// The guard is per execution context and shared by every event stream, so
/// a nested report on another stream is diverted too. A context that cannot
/// be named (neither the execution host nor the stream's boundary names
/// one, or the one named is `usize::MAX`) publishes every report, as the
/// guard cannot tell its nesting.
///
/// On a host that names contexts (the standard library names each thread),
/// every stream reads the same name for a context. On a host that does not,
/// the name comes from each stream's boundary, and two boundaries may name
/// one context differently: a nested report on a stream of another boundary
/// is then published once, and the report nested in that one goes to the
/// standard output, so the nesting still ends.
pub struct DispatchFailureReporting;

impl DispatchFailureReporting {
  /// Publishes `event` to `event_stream`, or writes it to the standard
  /// output when the caller's context is already publishing a report.
  ///
  /// The guard is released when the publish ends, also when a subscriber
  /// panics, so the next report of the context reaches the stream again.
  pub fn report<E>(event_stream: &EventStream, event: E)
  where
    E: LogEvent + Any + Send + Sync,
  {
    Self::report_from(event_stream.context(), event_stream, event);
  }

  /// Reports `event` as a report made on `context`.
  fn report_from<E>(context: Option<usize>, event_stream: &EventStream, event: E)
  where
    E: LogEvent + Any + Send + Sync,
  {
    let Some(context) = context.filter(|context| *context != NO_CONTEXT) else {
      event_stream.publish(event);
      return;
    };
    match Publishing::enter(context) {
      | Some(_publishing) => event_stream.publish(event),
      | None => execution_host::write_standard_out(&standard_out_line(&event)),
    }
  }
}

/// The mark of a context publishing a report, removed when dropped.
struct Publishing {
  context: usize,
}

impl Publishing {
  fn enter(context: usize) -> Option<Self> {
    let mut reporting = REPORTING.lock();
    if reporting.contains(&context) {
      return None;
    }
    reporting.push(context);
    Some(Self { context })
  }
}

impl Drop for Publishing {
  fn drop(&mut self) {
    let mut reporting = REPORTING.lock();
    if let Some(at) = reporting.iter().position(|context| *context == self.context) {
      reporting.swap_remove(at);
    }
  }
}

/// Formats `event` as Pekko's `StandardOutLogger` prints it, without the
/// timestamp and the thread, which a log event of the port does not carry.
/// A cause is printed as Pekko prints one without a stack trace.
fn standard_out_line(event: &dyn LogEvent) -> String {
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
