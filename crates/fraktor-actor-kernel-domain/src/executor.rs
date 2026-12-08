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

//! Pure judgments for acquiring an actor system's execution permit and
//! resolving fallback dispatcher executors.

mod fallback_executor_choice;
mod fallback_throughput_choice;
mod permit_acquire_decision;

pub use fallback_executor_choice::FallbackExecutorChoice;
pub use fallback_throughput_choice::FallbackThroughputChoice;
pub use permit_acquire_decision::PermitAcquireDecision;
