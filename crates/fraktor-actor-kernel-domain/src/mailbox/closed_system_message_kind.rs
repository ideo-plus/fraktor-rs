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

//! Classification of system messages arriving at a closed mailbox.

/// The routing-relevant kind of a system message that met a closed mailbox.
///
/// Mirrors the dispatch cases of Pekko's `DeadLetterActorRef.sendSystemMessage`
/// (`ActorRef.scala:711-722`) and `DeadLetterActorRef.!` (`ActorRef.scala:688-696`).
#[derive(Clone, Copy)]
pub enum ClosedSystemMessageKind {
  /// A `Watch(watchee, watcher)` request.
  Watch,
  /// An `Unwatch(watchee, watcher)` request.
  Unwatch,
  /// A `DeathWatchNotification(actor, existence_confirmed, address_terminated)`
  /// notice.
  DeathWatchNotification,
  /// A `Terminate` signal (including a resent stop after close).
  Terminate,
  /// Any other system message (`Create`, `Recreate`, `Suspend`, `Resume`,
  /// `Failed`, `Supervise`, `NoMessage`).
  Other,
}
