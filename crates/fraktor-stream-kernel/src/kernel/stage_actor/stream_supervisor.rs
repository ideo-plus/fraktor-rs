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

//! The stream supervisor a materializer runs its stages under (`Materializer.supervisor`).

use alloc::{format, string::String};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    logging::{LogClass, LogLevel, LogPublisher},
    ActorCreationError, FunctionRef, Props,
  },
  event::EventStream,
  message::Message,
};
use portable_atomic::{AtomicU64, Ordering};

use super::{IgnoredControl, StreamSupervisorActor};
use crate::kernel::sync::{Arc, LockCell};

/// `pekko.stream.materializer.stage-actor-drain-batch` (`reference.conf:91`).
const DEFAULT_DRAIN_BATCH: usize = 16;

static SUPERVISOR_COUNTER: AtomicU64 = AtomicU64::new(0);

/// The supervisor actor of a materializer: stage actors are function references on its cell, and
/// its system's event stream receives their warnings.
#[derive(Clone)]
pub struct StreamSupervisor {
  system: WeakActorSystem,
  actor: ActorRef,
  event_stream: EventStream,
  drain_batch: usize,
}

impl StreamSupervisor {
  /// Starts the supervisor actor below `/system` of `system`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the system refuses the actor, for example once it terminated.
  pub fn start(system: &ActorSystem) -> Result<Self, ActorCreationError> {
    let weak = system.downgrade();
    let index = SUPERVISOR_COUNTER.fetch_add(1, Ordering::Relaxed);
    let actor =
      weak.system_actor_of(Props::new(|| StreamSupervisorActor), format!("StreamSupervisor-{index}").as_str())?;
    Ok(Self { system: weak, actor, event_stream: system.event_stream(), drain_batch: DEFAULT_DRAIN_BATCH })
  }

  /// Returns a supervisor whose stage actors drain at most `batch` messages per turn
  /// (`stage-actor-drain-batch`, bounded to at least 1).
  #[must_use]
  pub fn with_drain_batch(mut self, batch: usize) -> Self {
    self.drain_batch = batch.max(1);
    self
  }

  /// Returns the supervisor's actor (`Materializer.supervisor`).
  #[must_use]
  pub const fn actor_ref(&self) -> &ActorRef {
    &self.actor
  }

  /// Returns the system the supervisor runs in.
  #[must_use]
  pub const fn system(&self) -> &WeakActorSystem {
    &self.system
  }

  /// Returns the system's event stream.
  #[must_use]
  pub const fn event_stream(&self) -> &EventStream {
    &self.event_stream
  }

  pub(crate) const fn drain_batch(&self) -> usize {
    self.drain_batch
  }

  /// Registers `handler` as a function reference on the supervisor's cell (`cell.addFunctionRef`).
  pub(crate) fn add_function_ref(
    &self,
    name: &str,
    handler: impl Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  ) -> FunctionRef {
    self.system.add_function_ref(&self.actor, name, handler)
  }

  /// Registers a function reference for a stage: `PoisonPill` and `Kill` are logged as sent to
  /// `kind` and ignored, every other message goes to `deliver` with its sender, the dead letters
  /// standing in for a missing one (`GraphStage.scala:255-271`, `ActorRefSource.scala:73-88`).
  pub(crate) fn register_function_ref(
    &self,
    kind: &'static str,
    name: &str,
    deliver: impl Fn(ActorRef, Message) + Send + Sync + 'static,
  ) -> FunctionRef {
    let event_stream = self.event_stream.clone();
    let no_sender = self.actor.no_sender();
    let path = Arc::new(LockCell::new(String::new()));
    let own_path = path.clone();
    let function_ref = self.add_function_ref(name, move |sender, message| {
      if let Some(control) = IgnoredControl::of(&message) {
        let path = own_path.with(|path| path.clone());
        Self::warn_ignored_control(&event_stream, kind, control, &path);
        return;
      }
      let sender = sender.cloned().unwrap_or_else(|| no_sender.clone());
      deliver(sender, message);
    });
    let text = format!("{}", function_ref.path());
    path.with(|slot| *slot = text);
    function_ref
  }

  /// Removes a function reference registered with [`add_function_ref`](Self::add_function_ref).
  pub(crate) fn remove_function_ref(&self, target: &FunctionRef) {
    self.system.remove_function_ref(&self.actor, target);
  }

  /// Logs the warning that a `PoisonPill` or `Kill` to a function reference is ignored
  /// (`GraphStage.scala:262-268`, `ActorRefSource.scala:79-84`).
  fn warn_ignored_control(event_stream: &EventStream, kind: &str, message_type: &str, path: &str) {
    let publisher = LogPublisher::new(event_stream, path, LogClass::new(0));
    publisher.log(
      LogLevel::Warning,
      "{} message sent to {}({}) will be ignored, since it is not a real Actor. Use a custom message type to \
       communicate with it instead.",
      &[message_type, kind, path],
    );
  }
}
