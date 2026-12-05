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

//! The messages between actors that the kernel itself sends.

use alloc::boxed::Box;
use alloc::string::String;
use core::fmt;

use crate::kernel::{
  actor_path::ActorPath, actor_ref::ActorRef, supervision::ErrorCause, supervision::FailureKind, sync::Arc,
};

/// The `ActorInitializationException` a failure is raised as.
///
/// Pekko builds it with the actor it names and a text that says where the
/// start failed, and its message is that text after the actor's path
/// (`ActorInitializationException.enrichedMessage`).
#[derive(Clone, Debug)]
pub(crate) struct Initialization {
  path: ActorPath,
  stage: InitializationStage,
}

#[derive(Clone, Copy, Debug)]
enum InitializationStage {
  /// The recipe or `pre_start` threw (`ActorCell.scala:694-699`).
  Creation,
  /// Creating the cell threw, so the start never reached the recipe
  /// (`dungeon/Dispatch.scala:114-121`).
  Cell,
}

impl Initialization {
  /// The failure of the recipe or `pre_start` of the actor at `path`.
  pub(crate) fn creation(path: ActorPath) -> Self {
    Self { path, stage: InitializationStage::Creation }
  }

  /// The failure to create the cell of the actor at `path`.
  pub(crate) fn cell(path: ActorPath) -> Self {
    Self { path, stage: InitializationStage::Cell }
  }

  /// Returns the path of the actor the exception names.
  pub(crate) fn path(&self) -> &ActorPath {
    &self.path
  }

  /// Returns the exception's message, with `root` as the message of the value
  /// that was thrown.
  pub(crate) fn message(&self, root: &str) -> String {
    let path = &self.path;
    match self.stage {
      | InitializationStage::Creation => {
        let root = if root.is_empty() { "No message available" } else { root };
        alloc::format!("{path}: exception during creation, root cause message: [{root}]")
      },
      | InitializationStage::Cell => alloc::format!("{path}: failure while creating ActorCell"),
    }
  }
}

/// A failure of one actor, which the `Failed` system message carries to
/// its parent.
///
/// Mirrors `org.apache.pekko.dispatch.sysmsg.Failed`: it keeps what the
/// parent's decision reads of the child. The number of restarts the child
/// has already used and the strategy it was started under live in the
/// parent's table, and the sender of the failed message lives in the
/// child's cell, so neither rides here.
#[derive(Clone, Debug)]
pub(crate) struct Failure {
  /// The child that failed.
  pub(crate) child: ActorRef,
  /// The actor where the failure began if supervision has changed the child.
  pub(crate) original_actor: Option<ActorPath>,
  /// The kind of the failure.
  pub(crate) kind: FailureKind,
  /// The name of the cause the failure is reported under.
  pub(crate) cause_name: &'static str,
  /// The message of the failure.
  pub(crate) message: String,
  /// The name of the type of the value that caused the failure, as
  /// `core::any::type_name` names it: where Pekko keeps the class of the
  /// original cause.
  pub(crate) cause_type: &'static str,
  /// The value that caused the failure, when the work raised one: where Pekko
  /// keeps the `Throwable` itself.
  pub(crate) cause_payload: Option<ErrorCause>,
  /// The `ActorInitializationException` the cause was raised as, if any.
  pub(crate) initialization: Option<Arc<Initialization>>,
  /// The actor path and cause of a failed restart ([`FailureKind::PostRestart`]).
  /// The path belongs to the actor whose restart failed, even when escalation
  /// changes the child that the next supervisor decides for.
  pub(crate) restart_cause: Option<Box<(ActorPath, RestartCause)>>,
  /// Whether this failure answers for one of the child's own children
  /// (its supervisor decider panicked on a child's `Failed`).
  pub(crate) escalation: bool,
}

/// What a restart was for, which the `Recreate` system message carries to
/// the child it restarts.
///
/// Mirrors the cause `org.apache.pekko.dispatch.sysmsg.Recreate` carries.
#[derive(Clone, Debug)]
pub(crate) struct RestartCause {
  /// The name of the cause the failure was reported under.
  pub(crate) cause_name: &'static str,
  /// The message of the failure.
  pub(crate) message: CauseMessage,
  /// The name of the type of the value that caused the failure, as
  /// `core::any::type_name` names it.
  pub(crate) cause_type: &'static str,
  /// The value that caused the failure, carried across the restart the way
  /// Pekko's `Recreate` carries the `Throwable` it answered.
  pub(crate) cause_payload: Option<ErrorCause>,
  /// The `ActorInitializationException` the cause was raised as, if any.
  pub(crate) initialization: Option<Arc<Initialization>>,
}

impl RestartCause {
  /// Returns the cause of a restart that answers `failure`.
  ///
  /// A failure of a restart itself keeps the cause that restart
  /// answered at the head of the chain its message carries, with that
  /// cause's own chain after it, so the sequence of failures that led
  /// to this restart stays traceable from the latest cause.
  pub(crate) fn of(failure: &Failure) -> Self {
    let mut caused_by = alloc::vec::Vec::new();
    if let Some((_, original)) = failure.restart_cause.as_deref() {
      caused_by.push(Self {
        cause_name: original.cause_name,
        message: CauseMessage::new(original.message.as_str().into()),
        cause_type: original.cause_type,
        cause_payload: original.cause_payload.clone(),
        initialization: original.initialization.clone(),
      });
      caused_by.extend(original.message.caused_by.iter().cloned());
    }
    Self {
      cause_name: failure.cause_name,
      message: CauseMessage { text: failure.message.clone(), caused_by },
      cause_type: failure.cause_type,
      cause_payload: failure.cause_payload.clone(),
      initialization: failure.initialization.clone(),
    }
  }
}

/// The message of a [`RestartCause`], with the chain of causes the
/// failure it reports wraps.
///
/// Mirrors the cause chain of the `Throwable` a Pekko `Recreate`
/// carries: the text is the failure's own message, and the chain holds
/// the causes that failure itself answered, nearest first, each with
/// its own name, type and message, so a failure of a restart keeps the
/// failures before it traceable in order. A cause that answers no
/// earlier failure carries an empty chain, and its `Debug` text is the
/// message alone, as a plain message prints.
#[derive(Clone)]
pub(crate) struct CauseMessage {
  /// The failure's own message.
  text: String,
  /// The causes the reported failure wraps, nearest first.
  caused_by: alloc::vec::Vec<RestartCause>,
}

impl CauseMessage {
  /// Returns a message with no chain.
  pub(crate) fn new(text: String) -> Self {
    Self { text, caused_by: alloc::vec::Vec::new() }
  }

  /// Returns the failure's own message.
  pub(crate) fn as_str(&self) -> &str {
    &self.text
  }
}

impl From<&str> for CauseMessage {
  fn from(text: &str) -> Self {
    Self::new(text.into())
  }
}

impl From<String> for CauseMessage {
  fn from(text: String) -> Self {
    Self::new(text)
  }
}

impl PartialEq<&str> for CauseMessage {
  fn eq(&self, other: &&str) -> bool {
    self.text == *other
  }
}

impl core::fmt::Debug for CauseMessage {
  fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
    write!(f, "{:?}", self.text)?;
    if !self.caused_by.is_empty() {
      write!(f, " (caused by {:?})", self.caused_by)?;
    }
    Ok(())
  }
}

/// The marker whose type name stands for Pekko's
/// `ActorInitializationException` as the original cause of a restart.
///
/// Pekko's `create` wraps a failure of the start in an
/// `ActorInitializationException`, so that class is the original cause a
/// `PreRestartException` names for a restart that answers a failed start.
/// The port keeps no value of this type; only its name travels, as the
/// `cause_type` of the failure of a start.
pub(crate) struct ActorInitializationException;

/// A message that drives the life of an actor rather than its behaviour.
///
/// Mirrors `org.apache.pekko.dispatch.sysmsg.SystemMessage`. A mailbox
/// keeps these in a queue of their own, and a run handles all that are
/// waiting before each normal message. A system message left in a
/// mailbox that closes, or sent to a closed one, goes to dead letters under
/// the dead letter rules: a suppressed kind as a `SuppressedDeadLetter`, and
/// every other kind as a `DeadLetter`.
#[derive(Clone, Debug)]
pub(crate) enum SystemMessage {
  /// Start the actor (Pekko's `Create`).
  Create,
  /// Suspend the actor, and pass the suspend on to its children (Pekko's
  /// `Suspend`).
  Suspend,
  /// Undo one suspend of the mailbox (Pekko's `Resume`).
  Resume {
    /// The cause of the failure this resume answers, when it answers
    /// one: the child that failure names as its perpetrator is resumed
    /// with the same cause, and a fatally failed child restarts for
    /// it. A resume that answers no failure carries none.
    cause: Option<RestartCause>,
  },
  /// Restart the actor for the cause the message carries (Pekko's
  /// `Recreate`).
  Recreate {
    /// What the restart was for.
    cause: RestartCause,
  },
  /// A child has failed (Pekko's `Failed`).
  ///
  /// The failure is boxed because the message is a value a mailbox returns
  /// when it is closed, and the failure itself is much larger than the other
  /// kinds (a child, a message, and the cause it carries).
  Failed(Box<Failure>),
  /// Stop the actor (Pekko's `Terminate`).
  Terminate,
  /// Ask the parent to point a deferred child (Pekko's `Supervise`).
  /// The port sends this only when the child still needs pointing (`async = true`).
  Supervise {
    /// The child whose reservation the parent points.
    child: ActorRef,
  },
  /// Register `watcher` as a watcher of `watchee` (Pekko's `Watch`).
  Watch {
    /// The actor to watch.
    watchee: ActorRef,
    /// The actor that watches it.
    watcher: ActorRef,
  },
  /// Remove `watcher` from the watchers of `watchee` (Pekko's `Unwatch`).
  Unwatch {
    /// The watched actor.
    watchee: ActorRef,
    /// The actor that stops watching it.
    watcher: ActorRef,
  },
  /// Tell a watcher that the actor it watched has stopped (Pekko's
  /// `DeathWatchNotification`). The same message frees a parent's name for
  /// the child that stopped, so a parent that also watches the child sees the
  /// `Terminated` after the name is free.
  DeathWatchNotification {
    /// The actor that stopped.
    actor: ActorRef,
    /// Whether the actor was known to be running when the watch was made.
    existence_confirmed: bool,
    /// Whether the whole address the actor lived at is gone.
    address_terminated: bool,
  },
}

impl SystemMessage {
  /// Returns the name of this message's kind, in the port's own namespace:
  /// the path of this module, as `core::any::type_name` gives it for the
  /// enum, and the kind's name. The path follows the crate that defines the
  /// enum, as a type name does.
  ///
  /// Mirrors the `getClass.getName` a dead letter listener reads for a
  /// system message in Pekko: the port wraps the enum in a `Message`, whose
  /// type name is the enum's for every kind, so the listener reads this
  /// name instead and the kind survives into the log line.
  pub(crate) fn class_name(&self) -> &'static str {
    match self {
      | Self::Create => concat!(module_path!(), "::Create"),
      | Self::Suspend => concat!(module_path!(), "::Suspend"),
      | Self::Resume { .. } => concat!(module_path!(), "::Resume"),
      | Self::Recreate { .. } => concat!(module_path!(), "::Recreate"),
      | Self::Failed(_) => concat!(module_path!(), "::Failed"),
      | Self::Terminate => concat!(module_path!(), "::Terminate"),
      | Self::Supervise { .. } => concat!(module_path!(), "::Supervise"),
      | Self::Watch { .. } => concat!(module_path!(), "::Watch"),
      | Self::Unwatch { .. } => concat!(module_path!(), "::Unwatch"),
      | Self::DeathWatchNotification { .. } => {
        concat!(module_path!(), "::DeathWatchNotification")
      },
    }
  }
}

impl fmt::Display for SystemMessage {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Create => formatter.write_str("Create(None)"),
      | Self::Suspend => formatter.write_str("Suspend()"),
      | Self::Resume { cause: None } => formatter.write_str("Resume(null)"),
      | Self::Resume { cause: Some(cause) } => write!(formatter, "Resume({cause})"),
      | Self::Recreate { cause } => write!(formatter, "Recreate({cause})"),
      | Self::Failed(failure) => {
        write!(formatter, "Failed({},", failure.child)?;
        fmt_cause(formatter, failure.cause_name, &failure.message)?;
        write!(formatter, ",{})", failure.child.uid())
      },
      | Self::Terminate => formatter.write_str("Terminate()"),
      | Self::Supervise { child } => write!(formatter, "Supervise({child},true)"),
      | Self::Watch { watchee, watcher } => write!(formatter, "Watch({watchee},{watcher})"),
      | Self::Unwatch { watchee, watcher } => write!(formatter, "Unwatch({watchee},{watcher})"),
      | Self::DeathWatchNotification { actor, existence_confirmed, address_terminated } => {
        write!(formatter, "DeathWatchNotification({actor},{existence_confirmed},{address_terminated})")
      },
    }
  }
}

impl fmt::Display for RestartCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt_cause(formatter, self.cause_name, self.message.as_str())
  }
}

fn fmt_cause(formatter: &mut fmt::Formatter<'_>, name: &str, message: &str) -> fmt::Result {
  if message.is_empty() {
    formatter.write_str(name)
  } else {
    write!(formatter, "{name}: {message}")
  }
}
