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

//! Raises again a panic that the kernel caught and kept.
//!
//! A termination callback that panics does not cut the stop it runs in
//! short: the kernel catches it through the system's `FailureCatcher`,
//! finishes the stop, and hands the first value back to the thread that
//! drove it once the outermost call into the system returns (#637). The
//! kernel cannot raise a panic with a value of its own choosing without the
//! standard library, so it asks the adaptor.

use alloc::boxed::Box;
use core::any::Any;

/// Raises `payload` as a panic, as the code that threw it did.
pub(crate) fn resume_panic(payload: Box<dyn Any + Send>) -> ! {
  std::panic::resume_unwind(payload)
}
