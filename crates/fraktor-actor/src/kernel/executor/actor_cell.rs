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

//! One actor inside the executor, with the behaviour it runs.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use core::any::Any;

#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::{
  actor::BeforeInstallToken,
  actor::{Actor, ActorContext, BehaviorStack, DeathPactException, Props},
  actor_ref::ActorRef,
  executor::{Executor, FailedMessage},
  message::Message,
  supervision::{FailureCatcher, RunOutcome, SupervisorStrategy},
};

/// The key of one watched actor: its identifier, generation, and the address
/// of its delivery endpoint.
///
/// The endpoint identity keeps a detached no-op reference with the same
/// identifier and generation as a stopped actor distinct from the stopped
/// actor itself, which is what the UID-clash case needs.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub(crate) struct WatchKey(u64, u32, usize);

impl WatchKey {
  /// Builds the key of one watched actor.
  pub(crate) fn new(id: u64, generation: u32, endpoint: usize) -> Self {
    Self(id, generation, endpoint)
  }
}

/// The DeathWatch state of one cell (Pekko's `dungeon.DeathWatch`).
///
/// `watching` and `terminated_queued` belong to the watcher: they carry the
/// custom notice and the notices already on their way. `watched_by` belongs
/// to the watchee: it names the actors to tell when this cell stops.
#[derive(Default)]
pub(crate) struct DeathWatch {
  /// Pekko's `watching`: watched actor to its handle and optional custom
  /// notice.
  watching: BTreeMap<WatchKey, (ActorRef, Option<Message>)>,
  /// Pekko's `watchedBy`: the watchers of this cell.
  watched_by: BTreeMap<WatchKey, ActorRef>,
  /// Pekko's `terminatedQueued`: a notice already queued, with the custom
  /// message the watcher asked for.
  terminated_queued: BTreeMap<WatchKey, Option<Message>>,
}

impl DeathWatch {
  pub(crate) fn new() -> Self {
    Self::default()
  }

  /// Returns the registration for `key`, when this actor watches it.
  pub(crate) fn watching_entry(&self, key: &WatchKey) -> Option<&(ActorRef, Option<Message>)> {
    self.watching.get(key)
  }

  /// Registers `reference` as watched with `message`, replacing any existing
  /// registration for the key.
  pub(crate) fn insert_watching(&mut self, key: WatchKey, reference: ActorRef, message: Option<Message>) {
    self.watching.insert(key, (reference, message));
  }

  /// Returns whether this actor watches `key`.
  pub(crate) fn is_watching(&self, key: &WatchKey) -> bool {
    self.watching.contains_key(key)
  }

  /// Removes the registration for `key`, returning the watched handle and
  /// its custom notice.
  pub(crate) fn remove_watching(&mut self, key: &WatchKey) -> Option<(ActorRef, Option<Message>)> {
    self.watching.remove(key)
  }

  /// Takes every registration, leaving this actor watching nothing.
  pub(crate) fn take_watching(&mut self) -> alloc::vec::Vec<(ActorRef, Option<Message>)> {
    core::mem::take(&mut self.watching).into_values().collect()
  }

  /// Records `watcher` as watching this cell.
  pub(crate) fn insert_watched_by(&mut self, key: WatchKey, watcher: ActorRef) {
    self.watched_by.insert(key, watcher);
  }

  /// Removes `key` from the watchers of this cell.
  pub(crate) fn remove_watched_by(&mut self, key: &WatchKey) {
    self.watched_by.remove(key);
  }

  /// Takes every watcher, leaving none.
  pub(crate) fn take_watchers(&mut self) -> alloc::vec::Vec<ActorRef> {
    core::mem::take(&mut self.watched_by).into_values().collect()
  }

  /// Queues the notice of `key` unless one already waits, returning whether
  /// a new entry was added.
  pub(crate) fn queue_terminated(&mut self, key: WatchKey, message: Option<Message>) -> bool {
    match self.terminated_queued.entry(key) {
      | alloc::collections::btree_map::Entry::Vacant(slot) => {
        slot.insert(message);
        true
      },
      | alloc::collections::btree_map::Entry::Occupied(_) => false,
    }
  }

  /// Takes the queued notice of `key`, when one waits.
  pub(crate) fn take_terminated(&mut self, key: &WatchKey) -> Option<Option<Message>> {
    self.terminated_queued.remove(key)
  }

  /// Removes the queued notice of `key`, returning whether one waited.
  pub(crate) fn remove_terminated(&mut self, key: &WatchKey) -> bool {
    self.terminated_queued.remove(key).is_some()
  }

  /// Clears every queued notice and returns how many there were.
  pub(crate) fn clear_terminated(&mut self) -> usize {
    let count = self.terminated_queued.len();
    self.terminated_queued.clear();
    count
  }
}

/// An actor that the executor owns and drives.
///
/// Mirrors the mailbox-and-actor pair that an `org.apache.pekko.actor.ActorCell`
/// keeps: the executor owns the behaviour, the behaviour stack that `become`
/// installs, the recipe that created it, and the handle, and lends the context
/// out only while a message is being handled. The recipe and the strategy are
/// kept so the cell can be re-created after a failure, as a parent does for its
/// child.
pub(crate) struct ActorCell {
  behavior: Option<Box<dyn Actor>>,
  stack: BehaviorStack,
  self_ref: ActorRef,
  parent: Option<ActorRef>,
  props: Props,
  strategy: SupervisorStrategy,
  failed_start: bool,
  failed_fatally: bool,
  failed_message: Option<FailedMessage>,
  /// The DeathWatch state of this cell (Pekko's `dungeon.DeathWatch`).
  death_watch: DeathWatch,
  #[cfg(feature = "test-support")]
  handle: Option<ActorHandle>,
}

impl ActorCell {
  /// Creates a cell before the actor exists, so the executor can build the
  /// actor under a catcher that already belongs to a cell.
  pub(crate) fn pending(
    self_ref: ActorRef,
    parent: Option<ActorRef>,
    props: Props,
    strategy: SupervisorStrategy,
  ) -> Self {
    Self {
      behavior: None,
      stack: BehaviorStack::new(),
      self_ref,
      parent,
      props,
      strategy,
      failed_start: false,
      failed_fatally: false,
      failed_message: None,
      death_watch: DeathWatch::new(),
      #[cfg(feature = "test-support")]
      handle: None,
    }
  }

  /// Attaches the handle a test started this actor through, which the
  /// executor's test-support face writes into as the actor starts,
  /// restarts, and stops.
  #[cfg(feature = "test-support")]
  pub(crate) fn set_handle(&mut self, handle: ActorHandle) {
    self.handle = Some(handle);
  }

  /// Returns the handle a test started this actor through, when one is
  /// attached.
  #[cfg(feature = "test-support")]
  pub(crate) fn handle(&self) -> Option<&ActorHandle> {
    self.handle.as_ref()
  }

  /// Takes the snapshot the current instance publishes for a test's
  /// probe, or `None` when it publishes none.
  #[cfg(feature = "test-support")]
  pub(crate) fn probe_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    self.behavior.as_ref().and_then(|behavior| behavior.underlying_snapshot())
  }

  /// Returns the key of the actor's entry in the executor.
  pub(crate) fn key(&self) -> (u64, u32) {
    self.self_ref.key()
  }

  /// Returns the handle of the actor that this cell runs.
  pub(crate) fn self_ref(&self) -> ActorRef {
    self.self_ref.clone()
  }

  /// Returns the handle of the actor that started this actor, when it has one.
  pub(crate) fn parent(&self) -> Option<ActorRef> {
    self.parent.clone()
  }

  /// Returns the strategy this actor applies to its children.
  pub(crate) fn strategy(&self) -> &SupervisorStrategy {
    &self.strategy
  }

  /// Returns whether the recipe has built the behaviour for this cell.
  ///
  /// A cell that never finishes `pre_start` has no behaviour, and Pekko does not
  /// run `handleChildTerminated` for such a parent.
  pub(crate) fn is_created(&self) -> bool {
    self.behavior.is_some()
  }

  /// Takes the behaviour stack out of the cell so the executor can lend it to
  /// the context while the actor runs.
  pub(crate) fn take_stack(&mut self) -> BehaviorStack {
    core::mem::replace(&mut self.stack, BehaviorStack::new())
  }

  /// Puts the behaviour stack back after the actor has run.
  pub(crate) fn restore_stack(&mut self, stack: BehaviorStack) {
    self.stack = stack;
  }

  /// Takes the DeathWatch state out of the cell so the executor can lend it
  /// to the context while a lifecycle hook runs.
  pub(crate) fn take_death_watch(&mut self) -> DeathWatch {
    core::mem::take(&mut self.death_watch)
  }

  /// Puts the DeathWatch state back after the hook has run.
  pub(crate) fn restore_death_watch(&mut self, death_watch: DeathWatch) {
    self.death_watch = death_watch;
  }

  /// Returns the DeathWatch state of this cell.
  pub(crate) fn death_watch(&self) -> &DeathWatch {
    &self.death_watch
  }

  /// Returns the DeathWatch state of this cell to change.
  pub(crate) fn death_watch_mut(&mut self) -> &mut DeathWatch {
    &mut self.death_watch
  }

  /// Builds the behaviour from the recipe and runs its `pre_start`.
  ///
  /// The stack starts empty, so a `change_behavior` in `pre_start` installs the
  /// frame that answers the first message; with none installed the initial
  /// `receive` answers, as Pekko's `newActor` does when the stack is empty.
  ///
  /// The strategy the behaviour applies to its own children is read from
  /// `Actor::supervisor_strategy` and registered with the executor before
  /// `pre_start`, so a child that `pre_start` starts is placed under it.
  pub(crate) fn create(&mut self, context: &mut ActorContext<'_>) {
    let mut behavior = self.props.create_actor();
    context.register_parent_strategy(behavior.supervisor_strategy());
    behavior.pre_start(context);
    self.behavior = Some(behavior);
    #[cfg(feature = "test-support")]
    if let Some(handle) = &self.handle {
      handle.mark_started();
    }
  }

  /// Hands one message from `sender` to the current behaviour, under
  /// `catcher` when there is one, and returns how it ended with the sender.
  ///
  /// The context borrows the cell's own handle and behaviour stack, so the
  /// delivery copies neither, and a panic that unwinds out of it leaves the
  /// stack in the cell.
  pub(crate) fn receive(
    &mut self,
    executor: &mut Executor,
    message: Message,
    sender: ActorRef,
    catcher: Option<&dyn FailureCatcher>,
  ) -> (RunOutcome, ActorRef, Option<DeathPactException>) {
    let Self { behavior, stack, self_ref, death_watch, .. } = self;
    let mut context = ActorContext::new(self_ref, sender, executor, stack, death_watch);
    let outcome = match (behavior.as_mut(), catcher) {
      | (Some(behavior), Some(catcher)) => {
        let mut message = Some(message);
        catcher.run(&mut || {
          if let Some(message) = message.take() {
            context.run_behavior(behavior.as_mut(), message);
          }
        })
      },
      | (Some(behavior), None) => {
        context.run_behavior(behavior.as_mut(), message);
        RunOutcome::Completed
      },
      | (None, _) => RunOutcome::Completed,
    };
    let (sender, death_pact) = context.into_outcome_parts();
    (outcome, sender, death_pact)
  }

  /// Runs `pre_restart` on the current behaviour.
  pub(crate) fn pre_restart(&mut self, context: &mut ActorContext<'_>, reason: &(dyn Any + Send)) {
    if let Some(behavior) = self.behavior.as_mut() {
      behavior.pre_restart(context, reason);
    }
  }

  /// Replaces the behaviour with a fresh instance from the recipe and runs its
  /// `post_restart`, which is what Pekko's default `postRestart` does.
  ///
  /// The executor clears the behaviour stack before it calls this, as Pekko's
  /// `clearActorFields` does, so a `become` from before the restart is gone and
  /// the initial `receive` answers again. Mirrors what Pekko does for a
  /// restarted child: the old instance is discarded, the recipe creates the
  /// next one, and `postRestart` runs on it before any further message is
  /// handled. The handle stays the same, so a handle taken before the restart
  /// reaches the new instance. Like `create`, this registers the re-created
  /// instance's child-facing strategy from `Actor::supervisor_strategy` right
  /// after the recipe builds it and before `post_restart` runs, so the strategy
  /// is built from the fields the recipe sets, as Pekko evaluates
  /// `supervisorStrategy` when it constructs the instance.
  pub(crate) fn restart(&mut self, context: &mut ActorContext<'_>) {
    let mut behavior = self.props.create_actor();
    behavior.initialize_before_install(context, BeforeInstallToken::new());
    context.register_parent_strategy(behavior.supervisor_strategy());
    self.behavior = Some(behavior);
    if let Some(behavior) = self.behavior.as_mut() {
      behavior.post_restart(context);
    }
    #[cfg(feature = "test-support")]
    if let Some(handle) = &self.handle {
      handle.note_restart();
    }
  }

  /// Runs the context-carrying stop hook on the behaviour, if the actor was
  /// created.
  ///
  /// The hook defaults to `post_stop`, so a behaviour that only overrides
  /// `post_stop` keeps working, while a behaviour that needs the message's
  /// original sender in `post_stop_with_context` receives it. This is the hook
  /// the stop path runs, so the failing child's original sender reaches only
  /// it.
  pub(crate) fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) {
    if let Some(behavior) = self.behavior.as_mut() {
      behavior.post_stop_with_context(context);
    }
  }

  /// Returns whether a restart of this cell failed in its recipe or in
  /// `post_restart`, which Pekko's `finishRecreate` marks by setting the
  /// cell's fatal failure state.
  ///
  /// A fatally failed cell skips the next `pre_restart`, as Pekko's
  /// `faultRecreate` does for an actor in this state: the hook belongs to
  /// the failed restart, and the instance installed in the cell keeps its
  /// `post_stop` for the stop a later decision may send. The state is not
  /// cleared by a later successful restart or by the clearing of the
  /// ordinary failure record.
  pub(crate) fn is_failed_fatally(&self) -> bool {
    self.failed_fatally
  }

  /// Records that a restart of this cell failed in its recipe or in
  /// `post_restart`.
  pub(crate) fn mark_failed_fatally(&mut self) {
    self.failed_fatally = true;
  }

  /// Returns whether the start of this cell failed: the mark that there
  /// is no instance, which a retry of the start clears.
  pub(crate) fn has_failed_start(&self) -> bool {
    self.failed_start
  }

  /// Records that the start failed.
  pub(crate) fn record_start_failure(&mut self) {
    self.failed_start = true;
  }

  /// Forgets the failed start, as a retry of the start does, and returns
  /// whether there was one.
  pub(crate) fn take_start_failure(&mut self) -> bool {
    core::mem::take(&mut self.failed_start)
  }

  /// Returns the sender of the message whose handling failed, which
  /// `post_stop` and `pre_restart` see as `sender()` (Pekko's
  /// `currentMessage`, which a failure leaves on the failed envelope).
  pub(crate) fn failed_sender(&self) -> Option<ActorRef> {
    self.failed_message.as_ref().map(|failed| failed.sender.clone())
  }

  /// Returns the name of the type of the message whose handling failed,
  /// which a `PreRestartException` names beside the original cause
  /// (Pekko's `optionalMessage` of `faultRecreate`). Kept in the same
  /// record as [`failed_sender`](Self::failed_sender).
  pub(crate) fn failed_message_type(&self) -> Option<&'static str> {
    self.failed_message.as_ref().map(|failed| failed.message_type)
  }

  /// Records or clears the failed message as one record.
  pub(crate) fn set_failed_message(&mut self, failed_message: Option<FailedMessage>) {
    self.failed_message = failed_message;
  }
}
