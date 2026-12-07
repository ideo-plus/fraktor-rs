// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! No-op logger used by `ActorContextAdapter` before kernel log wiring.

use crate::{
  behavior::FailureCause,
  logging::{ActorLogger, LogLevel},
};

/// A logger that discards every log entry.
pub(crate) struct NoopActorLogger;

impl NoopActorLogger {
  /// Returns a static reference to the shared no-op logger.
  pub(crate) const fn instance() -> &'static Self {
    &Self
  }
}

impl ActorLogger for NoopActorLogger {
  fn log(&self, _level: LogLevel, _message: &str, _cause: Option<FailureCause>, _marker: Option<&str>) {}

  fn is_enabled(&self, _level: LogLevel) -> bool {
    false
  }
}
