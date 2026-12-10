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
  mem,
};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef as ClassicActorRef,
  supervision::{Directive, FailureCause, SupervisorStrategy},
};
use spin::Mutex;

use crate::{
  actor_ref::ActorRef,
  context::ErasedMessageAdapter,
  internal::{
    adapter::{PendingSupervisorSignals, SupervisionRecords},
    supervision::TypedActorFailedError,
    timer::{ActorTimers, ActorTimersHandle, ErasedTimerPayload},
  },
};

/// The registered message adapters, their shared reference, the timers, and
/// the supervision records of one typed actor.
///
/// Mirrors the state Pekko's `ActorContextImpl` keeps for an actor:
/// `messageAdapters`, `_messageAdapterRef` and the lazily made `timer`
/// (`ActorContextImpl.scala:109-126`), and the `failures` that
/// `ActorAdapter` records for its children (`ActorAdapter.scala:272-277`).
pub(crate) struct ActorAdapterState<T: 'static> {
  pub(crate) message_adapters: Vec<(TypeId, ErasedMessageAdapter<Box<dyn Any + Send>>)>,
  pub(crate) message_adapter_ref: Option<ActorRef<Box<dyn Any + Send>>>,
  pub(crate) timers: Option<Arc<ActorTimers<ErasedTimerPayload>>>,
  pub(crate) watched_refs: Arc<Mutex<Vec<ClassicActorRef>>>,
  pub(crate) pending_supervisor_signals: Arc<PendingSupervisorSignals>,
  pub(crate) child_failures: Arc<Mutex<Vec<(ClassicActorRef, FailureCause)>>>,
  typed_children: Arc<Mutex<Vec<ClassicActorRef>>>,
  pub(crate) nested_on_failure: Vec<(usize, Box<dyn Any + Send>)>,
  _message: PhantomData<fn(T)>,
}

impl<T: 'static> ActorAdapterState<T> {
  /// The state of an incarnation that has registered nothing yet, on the
  /// supervision `records` its actor keeps across incarnations (see
  /// [`SupervisionRecords`]).
  pub(crate) fn new(records: SupervisionRecords) -> Self {
    Self {
      message_adapters: Vec::new(),
      message_adapter_ref: None,
      timers: None,
      watched_refs: records.watched_refs,
      pending_supervisor_signals: Arc::new(PendingSupervisorSignals::new()),
      child_failures: records.child_failures,
      typed_children: records.typed_children,
      nested_on_failure: Vec::new(),
      _message: PhantomData,
    }
  }

  /// Returns the strategy the actor supervises its children with.
  ///
  /// Mirrors `ActorAdapter.supervisorStrategy` (`ActorAdapter.scala:236-270`):
  /// the failure of a watched child is kept for its `ChildFailed` signal, a
  /// typed child is stopped, since it has already applied its own
  /// supervision, and a classic child is decided by the classic
  /// `defaultDecider`, which restarts it after an exception and stops it
  /// after a failure to start. The kernel logs the failure at `Error`, as
  /// the original logs it before it decides, except a `TypedActorFailedError`,
  /// which the child's typed supervision has already logged
  /// (`ActorAdapter.scala:240-243`).
  pub(crate) fn supervisor_strategy(&self) -> SupervisorStrategy {
    let failures = Arc::clone(&self.child_failures);
    let watched_refs = Arc::clone(&self.watched_refs);
    let typed_children = Arc::clone(&self.typed_children);
    let strategy = SupervisorStrategy::stopping_strategy().with_log_filter(|cause| !is_typed_actor_failed(cause));
    strategy.with_decider(move |child: &ClassicActorRef, cause: &FailureCause| {
      let is_typed = typed_children.lock().iter().any(|typed| typed == child);
      let is_watched = watched_refs.lock().iter().any(|w| w == child);
      if is_watched {
        let recorded_cause = unwrap_typed_actor_failed(cause).unwrap_or_else(|| cause.clone());
        let replaced = {
          let mut guard = failures.lock();
          if let Some(existing) = guard.iter_mut().find(|(c, _)| c == child) {
            Some(mem::replace(&mut existing.1, recorded_cause))
          } else {
            guard.push((child.clone(), recorded_cause));
            None
          }
        };
        drop(replaced);
      }
      if is_typed {
        Directive::Stop
      } else {
        SupervisorStrategy::default_decider(child, cause)
      }
    })
  }

  /// Remembers `child` as a typed child of the actor.
  pub(crate) fn remember_typed_child(&self, child: ClassicActorRef) {
    let removed = self.forget_typed_children(|_| false);
    self.typed_children.lock().push(child);
    drop(removed);
  }

  /// Forgets `child` once it has terminated.
  pub(crate) fn forget_typed_child(&self, child: &ClassicActorRef) {
    let removed = self.forget_typed_children(|existing| existing == child);
    drop(removed);
  }

  /// Removes the typed children that `forget` picks and the ones that
  /// have stopped, whose `Terminated` an earlier incarnation may not have
  /// handled, and gives them back so that they are dropped after the lock
  /// is released.
  ///
  /// The incarnations of the actor and the strategies its children were
  /// started with share the list, and a decider may read it at any time, so
  /// a live child never leaves the list: the candidates are chosen on a
  /// copy, with no lock held, and only they are removed.
  fn forget_typed_children(&self, forget: impl Fn(&ClassicActorRef) -> bool) -> Vec<ClassicActorRef> {
    let snapshot = self.typed_children.lock().clone();
    let doomed: Vec<ClassicActorRef> =
      snapshot.into_iter().filter(|existing| forget(existing) || existing.is_terminated()).collect();
    let mut removed = Vec::new();
    {
      let mut typed = self.typed_children.lock();
      let mut index = 0;
      while index < typed.len() {
        if doomed.contains(&typed[index]) {
          removed.push(typed.swap_remove(index));
        } else {
          index += 1;
        }
      }
    }
    drop(doomed);
    removed
  }
}

impl<T: 'static> Drop for ActorAdapterState<T> {
  fn drop(&mut self) {
    if let Some(timers) = self.timers.take() {
      timers.cancel_every_timer();
    }
  }
}

/// Returns whether `cause` is a failure the child's typed supervision has
/// already handled, directly or inside the wrapper of a failure to start.
fn is_typed_actor_failed(cause: &FailureCause) -> bool {
  cause.is::<TypedActorFailedError>() || cause.cause().is_some_and(FailureCause::is::<TypedActorFailedError>)
}

/// Returns the cause a `TypedActorFailedError` carries.
fn unwrap_typed_actor_failed(cause: &FailureCause) -> Option<FailureCause> {
  cause.with_ref::<TypedActorFailedError, _>(|wrapped| FailureCause::from(wrapped.cause().clone())).ok().flatten()
}
