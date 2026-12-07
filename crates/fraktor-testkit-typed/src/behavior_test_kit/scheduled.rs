// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The effect of calling `ActorContext::schedule_once`.

use std::{any::Any, convert::Infallible, fmt, sync::Arc, time::Duration};

use fraktor_actor_typed::actor_ref::ActorRef;

/// A one-shot message scheduled through `ActorContext::schedule_once`.
///
/// Mirrors `Effect.Scheduled`.
#[derive(Clone)]
pub struct Scheduled {
  delay: Duration,
  target: ActorRef<Infallible>,
  message: Arc<dyn Any + Send + Sync>,
}

impl Scheduled {
  /// Creates a recorded `Scheduled` effect.
  pub(crate) fn new(delay: Duration, target: ActorRef<Infallible>, message: Arc<dyn Any + Send + Sync>) -> Self {
    Self { delay, target, message }
  }

  /// Returns the delay after which the message was scheduled to be sent.
  pub fn delay(&self) -> Duration {
    self.delay
  }

  /// Returns the target actor reference with its message type erased.
  pub fn target(&self) -> &ActorRef<Infallible> {
    &self.target
  }

  /// Borrows the scheduled message as `&U` when it has type `U`.
  pub fn message_ref<U: 'static>(&self) -> Option<&U> {
    self.message.downcast_ref::<U>()
  }
}

impl PartialEq for Scheduled {
  fn eq(&self, other: &Self) -> bool {
    self.delay == other.delay && self.target == other.target && Arc::ptr_eq(&self.message, &other.message)
  }
}

impl Eq for Scheduled {}

impl fmt::Debug for Scheduled {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("Scheduled").field("delay", &self.delay).field("target", &self.target).finish()
  }
}
