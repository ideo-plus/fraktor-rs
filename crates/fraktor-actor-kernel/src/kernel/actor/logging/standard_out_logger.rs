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

//! The logger that prints log events to the host's standard output.

use crate::kernel::actor::logging::{EventSink, LogEvent, StdOutLogger};
use crate::kernel::execution_host;
use crate::kernel::sync::Arc;

/// Prints each log event it is given to the host's standard output.
///
/// Mirrors `org.apache.pekko.event.Logging.StandardOutLogger`, the logger
/// without a mailbox that prints before the configured loggers start and
/// what must not be handed to an actor. It prints in the format of
/// [`StdOutLogger`], through the execution host's `write_standard_out`, which
/// writes nothing on a host without a standard output. As an [`EventSink`] it
/// can be the system's sink.
#[derive(Clone, Copy, Debug, Default)]
pub struct StandardOutLogger;

impl StdOutLogger for StandardOutLogger {
  fn println(&self, line: &str) {
    execution_host::write_standard_out(line);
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
