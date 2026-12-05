// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The behavior that `Behaviors::receive` builds.

use alloc::boxed::Box;

use crate::{
  behavior::{Behavior, ExtensibleBehavior, Signal},
  context::ActorContext,
};

/// Handles a message with the given function.
type OnMessage<T> = Box<dyn Fn(&mut dyn ActorContext<T>, T) -> Behavior<T> + Send + Sync>;

/// A behavior that hands each message to a function and leaves every signal
/// unhandled.
///
/// Mirrors `BehaviorImpl.ReceiveBehavior` and `ReceiveMessageBehavior` without
/// a signal handler, whose `unhandledSignal` leaves every signal unhandled.
pub(crate) struct ReceiveBehavior<T: 'static> {
  on_message: OnMessage<T>,
}

impl<T: 'static> ReceiveBehavior<T> {
  pub(crate) fn new(on_message: OnMessage<T>) -> Self {
    Self { on_message }
  }
}

impl<T: 'static> ExtensibleBehavior<T> for ReceiveBehavior<T> {
  fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Behavior<T> {
    (self.on_message)(ctx, message)
  }

  fn receive_signal(&self, _ctx: &mut dyn ActorContext<T>, _signal: &Signal) -> Behavior<T> {
    Behavior::unhandled()
  }
}
