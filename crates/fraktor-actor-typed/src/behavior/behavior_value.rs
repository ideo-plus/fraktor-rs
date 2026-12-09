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

//! The behavior of a typed actor and its interpreter.

use alloc::sync::Arc;
use core::fmt;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{BehaviorInterceptor, DeathPactException, ExtensibleBehavior, Signal},
  context::ActorContext,
  internal::{behavior::InterceptorBehavior, supervision::SupervisorSignal},
};

/// Builds the behavior a deferred behavior stands for.
type Factory<T> = Arc<dyn Fn(&mut dyn ActorContext<T>) -> Result<Behavior<T>, ActorError> + Send + Sync>;

/// How an actor reacts to its next message or signal.
///
/// Mirrors `org.apache.pekko.actor.typed.Behavior`, and the interpreter of its
/// companion object. A behavior is an immutable value. Handling a message or
/// a signal yields the behavior for the next one: `same` keeps the current
/// behavior, `unhandled` keeps it and reports the input as unhandled, and a
/// deferred behavior is replaced by the behavior its factory builds when it
/// is started.
pub struct Behavior<T: 'static> {
  kind: Kind<T>,
}

/// The variants Pekko tells apart by `BehaviorTags`.
enum Kind<T: 'static> {
  Extensible(Arc<dyn ExtensibleBehavior<T>>),
  Intercepted(Arc<InterceptorBehavior<T>>),
  Deferred(Factory<T>),
  Empty,
  Ignore,
  Unhandled,
  Same,
  Stopped,
  Failed(ActorError),
}

/// What a behavior is asked to interpret.
enum Input<'a, T: 'static> {
  Message(T),
  Signal(&'a Signal),
}

impl<T: 'static> Behavior<T> {
  /// Wraps a behavior that handles messages and signals itself.
  ///
  /// Mirrors extending `ExtensibleBehavior`.
  pub fn from_extensible(behavior: Arc<dyn ExtensibleBehavior<T>>) -> Self {
    Self { kind: Kind::Extensible(behavior) }
  }

  pub(crate) fn intercepted(behavior: InterceptorBehavior<T>) -> Self {
    Self { kind: Kind::Intercepted(Arc::new(behavior)) }
  }

  pub(crate) fn deferred(factory: Factory<T>) -> Self {
    Self { kind: Kind::Deferred(factory) }
  }

  pub(crate) const fn empty() -> Self {
    Self { kind: Kind::Empty }
  }

  pub(crate) const fn ignore() -> Self {
    Self { kind: Kind::Ignore }
  }

  pub(crate) const fn unhandled() -> Self {
    Self { kind: Kind::Unhandled }
  }

  pub(crate) const fn same() -> Self {
    Self { kind: Kind::Same }
  }

  pub(crate) const fn stopped() -> Self {
    Self { kind: Kind::Stopped }
  }

  pub(crate) const fn failed(cause: ActorError) -> Self {
    Self { kind: Kind::Failed(cause) }
  }

  pub(crate) fn failed_cause(&self) -> Option<&ActorError> {
    match &self.kind {
      | Kind::Failed(cause) => Some(cause),
      | _ => None,
    }
  }

  /// Returns whether an actor with this behavior keeps running.
  ///
  /// Mirrors `Behavior.isAlive`.
  pub fn is_alive(&self) -> bool {
    !matches!(self.kind, Kind::Stopped | Kind::Failed(_))
  }

  /// Returns whether this is the `unhandled` behavior.
  ///
  /// Mirrors `Behavior.isUnhandled`.
  pub fn is_unhandled(&self) -> bool {
    matches!(self.kind, Kind::Unhandled)
  }

  /// Returns whether this is the `same` behavior.
  pub fn is_same(&self) -> bool {
    matches!(self.kind, Kind::Same)
  }

  /// Returns whether this behavior is built by a factory when it starts.
  ///
  /// Mirrors `Behavior.isDeferred`.
  pub fn is_deferred(&self) -> bool {
    matches!(self.kind, Kind::Deferred(_))
  }

  /// Returns this behavior when an actor may start with it.
  ///
  /// Mirrors `Behavior.validateAsInitial`.
  ///
  /// # Panics
  ///
  /// Panics for `same` and `unhandled`, which only make sense relative to a
  /// current behavior.
  pub fn validate_as_initial(self) -> Self {
    assert!(!matches!(self.kind, Kind::Same | Kind::Unhandled), "cannot use {self:?} as initial behavior");
    self
  }

  /// Resolves this behavior, returned for an input, against `current`.
  ///
  /// Mirrors `Behavior.canonicalize`: `same` and `unhandled` become
  /// `current`, and a deferred behavior is built, with itself as the current
  /// behavior of what it builds.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when a deferred behavior factory fails.
  pub fn canonicalize(self, current: &Behavior<T>, ctx: &mut dyn ActorContext<T>) -> Result<Behavior<T>, ActorError> {
    let mut behavior = self;
    let mut current = current.clone();
    loop {
      match &behavior.kind {
        | Kind::Same | Kind::Unhandled => return Ok(current),
        | Kind::Deferred(factory) => {
          let next = factory(ctx)?;
          current = behavior;
          behavior = next;
        },
        | _ => return Ok(behavior),
      }
    }
  }

  /// Starts this behavior: builds a deferred behavior, including one nested
  /// in an interceptor.
  ///
  /// Mirrors `Behavior.start`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when starting a deferred or intercepted behavior
  /// fails.
  pub fn start(self, ctx: &mut dyn ActorContext<T>) -> Result<Behavior<T>, ActorError> {
    match &self.kind {
      | Kind::Deferred(factory) => {
        let next = factory(ctx)?;
        next.start(ctx)
      },
      | Kind::Intercepted(behavior) => {
        let nested = behavior.nested();
        let started = nested.clone().start(ctx)?;
        if started.is_instance(nested) {
          Ok(self)
        } else {
          Ok(Behavior::intercepted(behavior.replace_nested(started)))
        }
      },
      | _ => Ok(self),
    }
  }

  /// Lets this behavior handle `message`, and returns the next behavior.
  ///
  /// Mirrors `Behavior.interpretMessage`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when the behavior or its interceptor returns an
  /// error.
  ///
  /// # Panics
  ///
  /// Panics when this behavior is `same`, `unhandled` or deferred, which
  /// cannot handle an input before they are resolved or started.
  pub fn interpret_message(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    self.interpret(ctx, Input::Message(message))
  }

  /// Lets this behavior handle `signal`, and returns the next behavior.
  ///
  /// Mirrors `Behavior.interpretSignal`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when the signal handler or its interceptor returns
  /// an error.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::interpret_message`] does, and when a `Terminated` (or
  /// `ChildFailed`) signal is left unhandled: that is the death pact.
  pub fn interpret_signal(&self, ctx: &mut dyn ActorContext<T>, signal: &Signal) -> Result<Behavior<T>, ActorError> {
    let result = self.interpret(ctx, Input::Signal(signal))?;
    if let Some(terminated) = signal.terminated() {
      if result.is_unhandled() {
        return Err(ActorError::from(DeathPactException::new(terminated.actor_ref().clone())));
      }
    }
    Ok(result)
  }

  /// Delivers an internal [`SupervisorSignal`] through any active supervision
  /// interceptors in this behavior stack.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when a supervised restart or stash replay fails.
  #[doc(hidden)]
  pub fn interpret_supervisor_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: SupervisorSignal,
  ) -> Result<Behavior<T>, ActorError> {
    match &self.kind {
      | Kind::Intercepted(behavior) => {
        let next = behavior.receive_supervisor_signal(ctx, signal)?;
        next.start(ctx)
      },
      | _ => Ok(Behavior::same()),
    }
  }

  fn interpret(&self, ctx: &mut dyn ActorContext<T>, input: Input<'_, T>) -> Result<Behavior<T>, ActorError> {
    match &self.kind {
      | Kind::Same | Kind::Unhandled => panic!("cannot execute with [{self:?}] as behavior"),
      | Kind::Deferred(_) => panic!("deferred [{self:?}] should not be passed to interpreter"),
      | Kind::Ignore => Ok(Behavior::same()),
      | Kind::Stopped | Kind::Failed(_) => Ok(self.clone()),
      | Kind::Empty => Ok(Behavior::unhandled()),
      | Kind::Extensible(behavior) => {
        let next = match input {
          | Input::Message(message) => behavior.receive(ctx, message)?,
          | Input::Signal(signal) => behavior.receive_signal(ctx, signal)?,
        };
        next.start(ctx)
      },
      | Kind::Intercepted(behavior) => {
        let next = match input {
          | Input::Message(message) => behavior.receive(ctx, message)?,
          | Input::Signal(signal) => behavior.receive_signal(ctx, signal)?,
        };
        next.start(ctx)
      },
    }
  }

  /// Returns whether `predicate` holds for this behavior or for one nested in
  /// its interceptors.
  ///
  /// Mirrors `Behavior.existsInStack`.
  ///
  /// # Panics
  ///
  /// Panics when it reaches a deferred behavior, which must be started first.
  pub(crate) fn exists_in_stack(&self, predicate: &dyn Fn(&Behavior<T>) -> bool) -> bool {
    let mut behavior = self;
    loop {
      if predicate(behavior) {
        return true;
      }
      match &behavior.kind {
        | Kind::Intercepted(intercepted) => behavior = intercepted.nested(),
        | Kind::Deferred(_) => panic!(
          "Cannot verify behavior existence when there are deferred in the behavior stack, Behavior.start the stack \
           first. This is probably a bug, please create an issue. {behavior:?}"
        ),
        | _ => return false,
      }
    }
  }

  /// Returns the interceptor of this behavior, when it is an intercepted one.
  pub(crate) fn interceptor(&self) -> Option<&dyn BehaviorInterceptor<T>> {
    match &self.kind {
      | Kind::Intercepted(behavior) => Some(behavior.interceptor()),
      | _ => None,
    }
  }

  /// Returns whether `other` is this very behavior, as Pekko's `eq` does.
  pub(crate) fn is_instance(&self, other: &Behavior<T>) -> bool {
    match (&self.kind, &other.kind) {
      | (Kind::Extensible(left), Kind::Extensible(right)) => Arc::ptr_eq(left, right),
      | (Kind::Intercepted(left), Kind::Intercepted(right)) => Arc::ptr_eq(left, right),
      | (Kind::Deferred(left), Kind::Deferred(right)) => Arc::ptr_eq(left, right),
      | (Kind::Empty, Kind::Empty)
      | (Kind::Ignore, Kind::Ignore)
      | (Kind::Unhandled, Kind::Unhandled)
      | (Kind::Same, Kind::Same)
      | (Kind::Stopped, Kind::Stopped) => true,
      | _ => false,
    }
  }
}

impl<T: 'static> Clone for Behavior<T> {
  fn clone(&self) -> Self {
    let kind = match &self.kind {
      | Kind::Extensible(behavior) => Kind::Extensible(behavior.clone()),
      | Kind::Intercepted(behavior) => Kind::Intercepted(behavior.clone()),
      | Kind::Deferred(factory) => Kind::Deferred(factory.clone()),
      | Kind::Empty => Kind::Empty,
      | Kind::Ignore => Kind::Ignore,
      | Kind::Unhandled => Kind::Unhandled,
      | Kind::Same => Kind::Same,
      | Kind::Stopped => Kind::Stopped,
      | Kind::Failed(cause) => Kind::Failed(cause.clone()),
    };
    Self { kind }
  }
}

impl<T: 'static> fmt::Debug for Behavior<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match &self.kind {
      | Kind::Extensible(_) => formatter.write_str("Extensible"),
      | Kind::Intercepted(behavior) => write!(formatter, "Interceptor({:?})", behavior.nested()),
      | Kind::Deferred(_) => formatter.write_str("Deferred"),
      | Kind::Empty => formatter.write_str("Empty"),
      | Kind::Ignore => formatter.write_str("Ignore"),
      | Kind::Unhandled => formatter.write_str("Unhandled"),
      | Kind::Same => formatter.write_str("Same"),
      | Kind::Stopped => formatter.write_str("Stopped()"),
      | Kind::Failed(cause) => write!(formatter, "Failed({cause})"),
    }
  }
}
