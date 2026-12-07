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


//! The resizer a pool router consults to grow and shrink its pool.

use crate::kernel::routing::Routee;

/// Decides when and by how much a pool router changes its number of routees.
///
/// Mirrors `org.apache.pekko.routing.Resizer`. A pool that carries a resizer
/// asks it, for every message that is not a management message, whether it
/// is time to resize; when it is and no resize is in progress, the head
/// resizes the pool by the number [`Resizer::resize`] returns.
pub trait Resizer: Send + Sync {
  /// Returns whether it is time to resize.
  ///
  /// Mirrors `Resizer.isTimeForResize`. The counter is 0 for the initial
  /// resize, which runs before the first message, and continues with 1 for
  /// the first message. It is called on the thread that sends to the pool,
  /// so it may be called concurrently.
  fn is_time_for_resize(&self, message_counter: u64) -> bool;

  /// Returns the number of routees to add (positive) or remove (negative);
  /// 0 keeps the pool as it is.
  ///
  /// Mirrors `Resizer.resize`. It is called only in the context of the
  /// router head, when [`Resizer::is_time_for_resize`] returned `true` and
  /// no other resize is in progress.
  fn resize(&self, current_routees: &[Routee]) -> i32;

  /// Constrains a proposed total pool size to the bounds of this resizer.
  ///
  /// Mirrors `Resizer.clamp`, which `AdjustPoolSize` uses to respect the
  /// bounds. The default only keeps the size at least 1.
  fn clamp(&self, proposed_size: i32) -> i32 {
    proposed_size.max(1)
  }
}
