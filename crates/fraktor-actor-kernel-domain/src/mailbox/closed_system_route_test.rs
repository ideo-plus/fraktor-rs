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

//! Unit tests for [`ClosedSystemRoute`](super::ClosedSystemRoute).

use crate::mailbox::{ClosedSystemMessageKind, ClosedSystemRoute};

#[test]
fn closed_watch_replies_with_unconfirmed_death_watch_notification() {
  assert!(matches!(
    ClosedSystemRoute::decide(ClosedSystemMessageKind::Watch, false),
    ClosedSystemRoute::ReplyDeathWatchNotification { existence_confirmed: false, address_terminated: false }
  ));
  assert!(matches!(ClosedSystemRoute::decide(ClosedSystemMessageKind::Watch, true), ClosedSystemRoute::Drop));
}

#[test]
fn closed_terminate_is_published_as_suppressed_dead_letter() {
  assert!(matches!(
    ClosedSystemRoute::decide(ClosedSystemMessageKind::Terminate, false),
    ClosedSystemRoute::PublishSuppressedDeadLetter
  ));
  assert!(matches!(ClosedSystemRoute::decide(ClosedSystemMessageKind::Unwatch, false), ClosedSystemRoute::Drop));
  assert!(matches!(
    ClosedSystemRoute::decide(ClosedSystemMessageKind::DeathWatchNotification, false),
    ClosedSystemRoute::PublishTerminatedAsSuppressed
  ));
  assert!(matches!(
    ClosedSystemRoute::decide(ClosedSystemMessageKind::Other, false),
    ClosedSystemRoute::PublishDeadLetter
  ));
}
