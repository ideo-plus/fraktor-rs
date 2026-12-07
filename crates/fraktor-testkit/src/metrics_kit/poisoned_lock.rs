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

//! How the metrics kit takes its std locks.

use std::sync::LockResult;

/// Returns what a lock, or a wait on a condition variable, gave back, and
/// panics with the `PoisonError` when another thread panicked while it held
/// the lock.
///
/// A report that waits for a writer that panicked fails too, instead of
/// reading what the writer left half done; `MetricsKit`'s tests hold this.
#[cfg_attr(
  not(test),
  expect(clippy::expect_used, reason = "ほかのスレッドが lock を持ったまま panic したことを、この呼び手に伝える")
)]
pub(super) fn propagate_poison<G>(result: LockResult<G>) -> G {
  result.expect("another thread panicked while it held this lock")
}
