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

//! The Artery remote kernel (`no_std` + `alloc`): sans-IO state machines for TCP framing, the
//! envelope header, the handshake, and compression tables (#2404).
//!
//! The kernel reads and writes bytes only through `fraktor-remote-port`; the pure judgments
//! live in `fraktor-remote-kernel-domain` (`docs/design/remote-port-plan.md` §1-§2).

#![no_std]

extern crate alloc;

pub mod kernel;
