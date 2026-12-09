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

//! The intercepted behavior, seen from `around_receive`.

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{Behavior, Signal},
  context::ActorContext,
};

/// Passes a message on to the intercepted behavior.
///
/// Mirrors `BehaviorInterceptor.ReceiveTarget`.
pub struct ReceiveTarget<'a, T: 'static> {
  nested: &'a Behavior<T>,
}

impl<'a, T: 'static> ReceiveTarget<'a, T> {
  pub(crate) const fn new(nested: &'a Behavior<T>) -> Self {
    Self { nested }
  }

  /// Lets the intercepted behavior handle `message`, and returns its next
  /// behavior.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when handling `message` fails.
  pub fn apply(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    self.nested.interpret_message(ctx, message)
  }

  /// Delivers [`Signal::PreRestart`] to the intercepted behavior.
  ///
  /// Mirrors `ReceiveTarget.signalRestart`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when the `PreRestart` handler fails.
  pub fn signal_restart(&self, ctx: &mut dyn ActorContext<T>) -> Result<Behavior<T>, ActorError> {
    self.nested.interpret_signal(ctx, &Signal::PreRestart)
  }

  pub(crate) const fn behavior(&self) -> &'a Behavior<T> {
    self.nested
  }
}
