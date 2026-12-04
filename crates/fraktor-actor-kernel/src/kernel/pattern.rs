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

//! Future delivery and retry patterns for actors.
//!
//! Mirrors `org.apache.pekko.pattern.PipeToSupport` and
//! `org.apache.pekko.pattern.RetrySupport` for Rust futures.

#[cfg(feature = "blocking-api")]
mod ask_protocol;
mod pipe;
mod retry;

#[cfg(feature = "blocking-api")]
pub(crate) use ask_protocol::{AskDeadline, AskFailure, AskHandle, AskTimer};
pub use pipe::{pipe_to, pipe_to_selection};
pub use retry::{retry, retry_with};
