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

//! A wrapper that sees the inputs of a behavior first.

use core::any::{Any, TypeId};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{Behavior, PreStartTarget, ReceiveTarget, Signal, SignalTarget},
  context::ActorContext,
  internal::supervision::SupervisorSignal,
};

/// Sees the start, the messages and the signals of a behavior before it does.
///
/// Mirrors `org.apache.pekko.actor.typed.BehaviorInterceptor` with the same
/// outer and inner message type. One interceptor instance stays with the
/// behavior stack it was made for across every message, so state an
/// interceptor keeps lives in the interceptor itself. Only one interceptor
/// that [`is_same`](Self::is_same) as another stays in one behavior stack.
use core::ptr;
pub trait BehaviorInterceptor<T: 'static>: Any + Send + Sync {
  /// Intercepts the start of the behavior.
  ///
  /// Mirrors `aroundStart`. The default starts the intercepted behavior.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when starting the intercepted behavior fails.
  fn around_start(
    &self,
    ctx: &mut dyn ActorContext<T>,
    target: &PreStartTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    target.start(ctx)
  }

  /// Intercepts a message. Pass it on with `target`, or handle it here.
  ///
  /// Mirrors `aroundReceive`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when message interception or delegation fails.
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: T,
    target: &ReceiveTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError>;

  /// Intercepts a signal.
  ///
  /// Mirrors `aroundSignal`. The default passes the signal on.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when signal interception or delegation fails.
  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: &Signal,
    target: &SignalTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    target.apply(ctx, signal)
  }

  /// Returns whether `other` stands for this interceptor, so that a behavior
  /// stack keeps only one of them.
  ///
  /// Mirrors `isSame`. The default is identity.
  fn is_same(&self, other: &dyn BehaviorInterceptor<T>) -> bool {
    ptr::addr_eq(self as *const Self, other as *const dyn BehaviorInterceptor<T>)
  }

  /// Delivers an internal supervision timer signal through the interceptor stack.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when restarting or replaying stashed inputs fails.
  #[doc(hidden)]
  fn around_supervisor_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: SupervisorSignal,
    target: &Behavior<T>,
  ) -> Result<Behavior<T>, ActorError> {
    target.interpret_supervisor_signal(ctx, signal)
  }

  /// Returns the target error matcher when this interceptor is a typed supervisor.
  #[doc(hidden)]
  fn supervisor_matcher(&self) -> Option<Option<TypeId>> {
    None
  }
}
