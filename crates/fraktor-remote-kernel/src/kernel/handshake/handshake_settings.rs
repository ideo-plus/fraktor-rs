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

//! Handshake timing (`reference.conf` `handshake-timeout`, `handshake-retry-interval`,
//! `inject-handshake-interval`, `quarantine-idle-outbound-after`-driven liveness probes).

use core::time::Duration;

/// The intervals of the outbound handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandshakeSettings {
  /// `handshake-timeout`: the lane fails when the handshake does not complete in time.
  pub timeout: Duration,
  /// `handshake-retry-interval`: the resend interval while waiting for the reply.
  pub retry_interval: Duration,
  /// `inject-handshake-interval`: a `HandshakeReq` precedes the next user message after this.
  pub inject_interval: Duration,
  /// The idle time after which the control lane probes the peer's liveness.
  pub liveness_probe_interval: Duration,
}

impl HandshakeSettings {
  /// The defaults of `reference.conf`: 20 s, 1 s, 1 s, and the 1-hour liveness probe.
  pub const DEFAULT: Self = Self {
    timeout: Duration::from_secs(20),
    retry_interval: Duration::from_secs(1),
    inject_interval: Duration::from_secs(1),
    liveness_probe_interval: Duration::from_secs(3600),
  };
}
