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

//! What a typed actor keeps across its messages for its context.

use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::{
  any::{Any, TypeId},
  marker::PhantomData,
};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use spin::Mutex;

use crate::{
  actor_ref::ActorRef,
  context::ErasedMessageAdapter,
  internal::{
    adapter::PendingSupervisorSignals,
    timer::{ActorTimers, ActorTimersHandle, ErasedTimerPayload},
  },
};

/// The registered message adapters, their shared reference, and the timers
/// of one typed actor.
///
/// Mirrors the state Pekko's `ActorContextImpl` keeps for an actor:
/// `messageAdapters`, `_messageAdapterRef` and the lazily made `timer`
/// (`ActorContextImpl.scala:109-126`).
pub(crate) struct ActorAdapterState<T: 'static> {
  pub(crate) message_adapters: Vec<(TypeId, ErasedMessageAdapter<Box<dyn Any + Send>>)>,
  pub(crate) message_adapter_ref: Option<ActorRef<Box<dyn Any + Send>>>,
  pub(crate) timers: Option<Arc<ActorTimers<ErasedTimerPayload>>>,
  pub(crate) watched_refs: Arc<Mutex<Vec<ClassicActorRef>>>,
  pub(crate) pending_supervisor_signals: Arc<PendingSupervisorSignals>,
  pub(crate) nested_on_failure: Vec<(usize, Box<dyn Any + Send>)>,
  _message: PhantomData<fn(T)>,
}

impl<T: 'static> ActorAdapterState<T> {
  /// The state of an actor that has registered nothing yet.
  pub(crate) fn new() -> Self {
    Self {
      message_adapters: Vec::new(),
      message_adapter_ref: None,
      timers: None,
      watched_refs: Arc::new(Mutex::new(Vec::new())),
      pending_supervisor_signals: Arc::new(PendingSupervisorSignals::new()),
      nested_on_failure: Vec::new(),
      _message: PhantomData,
    }
  }
}

impl<T: 'static> Drop for ActorAdapterState<T> {
  fn drop(&mut self) {
    if let Some(timers) = self.timers.take() {
      timers.cancel_every_timer();
    }
  }
}
