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

//! The value a failure raised, as a supervisor sees it.

use alloc::{string::String, vec::Vec};
use core::any::Any;
use core::fmt;

use crate::kernel::{
  actor_path::ActorPath,
  supervision::{CauseReadBusy, ErrorCause, FailureKind},
  sync::Arc,
};

#[cfg(test)]
#[path = "failure_cause_test.rs"]
mod tests;

/// The value a failure raised, as a parent's decider receives it.
///
/// Mirrors the `Throwable` Pekko hands to a `Decider`
/// (`type Decider = PartialFunction[Throwable, Directive]`). Rust has no
/// exception hierarchy, so the wrappers Pekko throws around an actor's own
/// value are read through [`kind`](Self::kind) and the accessors instead of
/// as types of their own:
///
/// - `ActorInitializationException(actor, message, cause)` is a cause of kind
///   [`FailureKind::Initialization`] with [`actor_path`](Self::actor_path),
///   [`message`](Self::message), and [`cause`](Self::cause).
/// - `PostRestartException(actor, cause, originalCause)` is a cause of kind
///   [`FailureKind::PostRestart`] with [`actor_path`](Self::actor_path),
///   [`cause`](Self::cause), and [`original_cause`](Self::original_cause).
/// - `ActorKilledException` and `DeathPactException` are causes of kind
///   [`FailureKind::Killed`] and [`FailureKind::DeathPact`] whose value is the
///   port's [`ActorKilledException`](crate::kernel::actor::ActorKilledException)
///   and [`DeathPactException`](crate::kernel::actor::DeathPactException).
///
/// A clone shares the value, as Pekko passes one `Throwable` along an
/// escalation.
///
/// The causes a chain of failed restarts wraps are kept side by side, one
/// link each, so a chain of any length is built and dropped without
/// recursion.
#[derive(Clone)]
pub struct FailureCause {
  chain: Arc<Vec<CauseLink>>,
  at: usize,
}

/// One cause of a chain: a cause before the last is a failed restart that
/// wraps the next one as its original cause.
#[derive(Clone)]
pub(crate) struct CauseLink {
  kind: FailureKind,
  message: Option<String>,
  value: Option<ErrorCause>,
  actor_path: Option<ActorPath>,
  cause: Option<FailureCause>,
}

impl CauseLink {
  /// Returns the link for a value the actor raised itself.
  pub(crate) fn thrown(kind: FailureKind, message: Option<String>, value: Option<ErrorCause>) -> Self {
    Self { kind, message, value, actor_path: None, cause: None }
  }

  /// Returns the link for the wrapper Pekko raises around `cause` for the
  /// actor at `actor_path`.
  pub(crate) fn wrapping(kind: FailureKind, message: String, actor_path: ActorPath, cause: FailureCause) -> Self {
    Self { kind, message: Some(message), value: None, actor_path: Some(actor_path), cause: Some(cause) }
  }
}

impl FailureCause {
  /// Returns the cause for a value the actor raised itself.
  pub(crate) fn thrown(kind: FailureKind, message: Option<String>, value: Option<ErrorCause>) -> Self {
    Self::from_chain(alloc::vec![CauseLink::thrown(kind, message, value)])
  }

  /// Returns the first cause of `chain`, each of whose links before the last
  /// wraps the next one as its original cause.
  pub(crate) fn from_chain(chain: Vec<CauseLink>) -> Self {
    assert!(!chain.is_empty(), "a cause chain has at least one link");
    Self { chain: Arc::new(chain), at: 0 }
  }

  fn link(&self) -> &CauseLink {
    &self.chain[self.at]
  }

  /// Returns the class of the failure, as `defaultDecider` tells them apart.
  #[must_use]
  pub fn kind(&self) -> FailureKind {
    self.link().kind
  }

  /// Returns `Throwable.getMessage`: the text of the actor's panic, or the
  /// wrapper's own text, or `None` when the panic carried no text (where
  /// `getMessage` is `null`).
  #[must_use]
  pub fn message(&self) -> Option<&str> {
    self.link().message.as_deref()
  }

  /// Returns whether the value the actor raised has the concrete type `T`,
  /// as `case _: T` matches a `Throwable` of that class.
  ///
  /// A wrapper has no value of its own; read its [`cause`](Self::cause).
  pub fn is<T: Any>(&self) -> bool {
    self.link().value.as_ref().is_some_and(ErrorCause::is::<T>)
  }

  /// Borrows the value the actor raised as `&T` and calls `f` with it.
  ///
  /// Returns `Ok(None)` when there is no value or it has another type,
  /// [`CauseReadBusy`] when another reader holds a value of type `T`, and
  /// `Ok(Some(_))` with what `f` returned otherwise. The contract is the one
  /// of the `Error` event's `with_cause_ref`, which shares this value.
  ///
  /// # Errors
  ///
  /// Returns [`CauseReadBusy`] while another reader holds the value.
  pub fn with_ref<T: Any, R>(&self, f: impl FnOnce(&T) -> R) -> Result<Option<R>, CauseReadBusy> {
    match &self.link().value {
      | Some(value) => value.with_ref::<T, R>(f),
      | None => Ok(None),
    }
  }

  /// Returns `getCause` of a wrapper: the cause it was raised around.
  #[must_use]
  pub fn cause(&self) -> Option<&FailureCause> {
    self.link().cause.as_ref()
  }

  /// Returns `PostRestartException.originalCause`: the cause of the restart
  /// that failed. It shares the chain this cause belongs to.
  #[must_use]
  pub fn original_cause(&self) -> Option<FailureCause> {
    let next = self.at + 1;
    (next < self.chain.len()).then(|| Self { chain: Arc::clone(&self.chain), at: next })
  }

  /// Returns the actor a wrapper names (`ActorInitializationException.getActor`),
  /// as its path.
  #[must_use]
  pub fn actor_path(&self) -> Option<&ActorPath> {
    self.link().actor_path.as_ref()
  }
}

impl fmt::Debug for FailureCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let link = self.link();
    formatter
      .debug_struct("FailureCause")
      .field("kind", &link.kind)
      .field("message", &link.message)
      .field("actor_path", &link.actor_path)
      .field("cause", &link.cause)
      .field("original_causes", &(self.chain.len() - self.at - 1))
      .finish_non_exhaustive()
  }
}
