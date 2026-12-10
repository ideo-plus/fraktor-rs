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

//! Calls into an IO port with the stage's failure handling.

use fraktor_stream_port::PortIoError;

use crate::kernel::error::StreamError;

/// Runs a port call, turning its error and a panic in the adaptor into a [`StreamError`], so the
/// stage state taken out of its `SharedCore` is always put back and the `IoResult` completes.
pub(crate) fn port_call<R>(call: impl FnOnce() -> Result<R, PortIoError>) -> Result<R, StreamError> {
  StreamError::catching(call).and_then(|outcome| outcome.map_err(StreamError::from_error))
}
