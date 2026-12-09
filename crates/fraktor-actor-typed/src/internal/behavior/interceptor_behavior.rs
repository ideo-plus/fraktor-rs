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

//! A behavior wrapped in an interceptor.

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{Behavior, BehaviorInterceptor, PreStartTarget, ReceiveTarget, Signal, SignalTarget},
  context::ActorContext,
  internal::supervision::SupervisorSignal,
};

/// An interceptor and the behavior it intercepts.
///
/// Mirrors `org.apache.pekko.actor.typed.internal.InterceptorImpl`. Each
/// result is started and then de-duplicated: when the started behavior
/// already holds an interceptor that is the same as this one, it is returned
/// as it is; otherwise this interceptor wraps it again.
pub(crate) struct InterceptorBehavior<T: 'static> {
  interceptor: Arc<dyn BehaviorInterceptor<T>>,
  nested: Behavior<T>,
}

impl<T: 'static> InterceptorBehavior<T> {
  pub(crate) fn new(interceptor: Arc<dyn BehaviorInterceptor<T>>, nested: Behavior<T>) -> Self {
    Self { interceptor, nested }
  }

  pub(crate) fn nested(&self) -> &Behavior<T> {
    &self.nested
  }

  pub(crate) fn interceptor(&self) -> &dyn BehaviorInterceptor<T> {
    self.interceptor.as_ref()
  }

  /// Returns this interceptor over `nested`.
  pub(crate) fn replace_nested(&self, nested: Behavior<T>) -> Self {
    Self::new(self.interceptor.clone(), nested)
  }

  /// Starts the intercepted behavior through the interceptor.
  ///
  /// Mirrors `InterceptorImpl.preStart`.
  pub(crate) fn pre_start(&self, ctx: &mut dyn ActorContext<T>) -> Result<Behavior<T>, ActorError> {
    let started = self.interceptor.around_start(ctx, &PreStartTarget::new(&self.nested))?;
    self.deduplicate(started, ctx)
  }

  pub(crate) fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    let result = self.interceptor.around_receive(ctx, message, &ReceiveTarget::new(&self.nested))?;
    self.deduplicate(result, ctx)
  }

  pub(crate) fn receive_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: &Signal,
  ) -> Result<Behavior<T>, ActorError> {
    let result = self.interceptor.around_signal(ctx, signal, &SignalTarget::new(&self.nested))?;
    self.deduplicate(result, ctx)
  }

  pub(crate) fn receive_supervisor_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: SupervisorSignal,
  ) -> Result<Behavior<T>, ActorError> {
    let result = self.interceptor.around_supervisor_signal(ctx, signal, &self.nested)?;
    self.deduplicate(result, ctx)
  }

  fn deduplicate(&self, result: Behavior<T>, ctx: &mut dyn ActorContext<T>) -> Result<Behavior<T>, ActorError> {
    let started = result.start(ctx)?;
    if started.is_unhandled() || started.is_same() || !started.is_alive() {
      return Ok(started);
    }
    let interceptor = self.interceptor.as_ref();
    let duplicate = started.exists_in_stack(&|behavior: &Behavior<T>| {
      behavior.interceptor().is_some_and(|other| interceptor.is_same(other))
    });
    if duplicate {
      Ok(started)
    } else {
      Ok(Behavior::intercepted(self.replace_nested(started)))
    }
  }
}
