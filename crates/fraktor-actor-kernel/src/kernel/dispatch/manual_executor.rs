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

//! The dispatcher that runs mailboxes when a caller drives it by hand.

use alloc::collections::{BTreeMap, VecDeque};
use alloc::vec::Vec;

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

#[cfg(feature = "blocking-api")]
use crate::kernel::actor_ref::ActorRef;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor_system::WaitDrivers;
use crate::kernel::dispatch::Mailbox;
use crate::kernel::dispatch::MailboxCell;
use crate::kernel::dispatch::ManualTask;
use crate::kernel::sync::Arc;
use crate::kernel::sync::LockCell;
#[cfg(feature = "blocking-api")]
use crate::kernel::sync::Weak;
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::WakeSignal;

/// The work of a dispatcher that runs only when its caller drives it
/// (`run_one`, `run_until_idle`), first in, first out.
///
/// Plays the part of Pekko's `CallingThreadDispatcher` for the hand-driven
/// system: a mailbox that wins its
/// scheduled bit is put here as a [`ManualTask::Run`], and the caller's thread
/// takes it out and runs it. A mailbox reaches this only through its `Weak`
/// back-edge (condition 2 of the ownership model's revision). Once its system
/// terminates, it takes no more work.
pub(crate) struct ManualExecutor<C> {
  tasks: LockCell<Option<ManualQueue<C>>>,
  user_guardian: Option<(u64, u32)>,
  signal: Option<Arc<dyn WakeSignal>>,
  key: usize,
  pending_dwms: AtomicUsize,
  /// The contexts whose blocking waits may drive the system, so that a wait
  /// for a reply from an actor of the system finds them.
  #[cfg(feature = "blocking-api")]
  wait_drivers: Option<Arc<WaitDrivers>>,
  /// The dead letters of the system, which a message sent to one of its actors
  /// without a sender names as its sender.
  #[cfg(feature = "blocking-api")]
  dead_letters: Weak<ActorRef>,
}

impl<C: MailboxCell> ManualExecutor<C> {
  /// Creates an empty dispatcher for the system whose shard key is `key`.
  /// `signal`, when given, is raised whenever the list of work stops being
  /// empty.
  pub(crate) fn new(key: usize, signal: Option<Arc<dyn WakeSignal>>, locks: &dyn LockFactory) -> Self {
    Self {
      tasks: LockCell::new(locks.new_lock(), "ManualExecutor::tasks", Some(ManualQueue::new())),
      user_guardian: None,
      signal,
      key,
      pending_dwms: AtomicUsize::new(0),
      #[cfg(feature = "blocking-api")]
      wait_drivers: None,
      #[cfg(feature = "blocking-api")]
      dead_letters: Weak::new(),
    }
  }

  /// The dispatcher, knowing the contexts whose blocking waits may drive its
  /// system.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn with_wait_drivers(mut self, wait_drivers: Arc<WaitDrivers>) -> Self {
    self.wait_drivers = Some(wait_drivers);
    self
  }

  /// The dispatcher, knowing the dead letters of its system.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn with_dead_letters(mut self, dead_letters: Weak<ActorRef>) -> Self {
    self.dead_letters = dead_letters;
    self
  }

  /// Returns the dead letters of the dispatcher's system, or `None` once the
  /// system is gone.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn dead_letters(&self) -> Option<ActorRef> {
    self.dead_letters.upgrade().map(|dead_letters| dead_letters.as_ref().clone())
  }

  /// Returns the contexts whose blocking waits may drive the dispatcher's
  /// system.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn wait_drivers(&self) -> Option<Arc<WaitDrivers>> {
    self.wait_drivers.clone()
  }

  pub(crate) fn with_user_guardian(mut self, guardian: (u64, u32)) -> Self {
    self.user_guardian = Some(guardian);
    self.tasks.with(|tasks| {
      if let Some(queue) = tasks {
        queue.user_guardian = Some(guardian);
      }
    });
    self
  }

  /// Returns the shard key of the system this dispatcher belongs to.
  pub(crate) fn key(&self) -> usize {
    self.key
  }

  /// Records one `DeathWatchNotification` enqueued into a mailbox this dispatcher runs.
  pub(crate) fn inc_pending_dwms(&self) {
    self.pending_dwms.fetch_add(1, Ordering::Relaxed);
  }

  /// Releases one pending `DeathWatchNotification` after it is handled or drained.
  pub(crate) fn dec_pending_dwms(&self) {
    self.pending_dwms.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| Some(n.saturating_sub(1))).ok();
  }

  /// Returns the number of `DeathWatchNotification`s currently queued for this dispatcher.
  pub(crate) fn pending_dwms(&self) -> usize {
    self.pending_dwms.load(Ordering::Relaxed)
  }

  /// Clears the pending `DeathWatchNotification` count when the system stops.
  pub(crate) fn clear_pending_dwms(&self) {
    self.pending_dwms.store(0, Ordering::Relaxed);
  }

  /// Puts `task` at the end of the list. After the system has terminated,
  /// or when it is a run of a mailbox that has closed, the task is dropped,
  /// outside the lock.
  ///
  /// The closed check is inside the lock: a stop closes the mailbox and then
  /// takes its runs under the same lock, so a run reserved before the close
  /// and handed over after it cannot stay behind.
  pub(crate) fn submit(&self, task: ManualTask<C>) {
    self.enqueue(task, false);
  }

  /// Puts `task` at the front of the list, ahead of the work that
  /// already waits. After the system has terminated, the task is
  /// dropped, outside the lock.
  pub(crate) fn prepend(&self, task: ManualTask<C>) {
    self.enqueue(task, true);
  }

  fn enqueue(&self, task: ManualTask<C>, first: bool) {
    let refused = self.tasks.with(|tasks| match tasks {
      | Some(_) if matches!(&task, ManualTask::Run(run) if run.mailbox_is_closed()) => Err(task),
      | Some(queue) => {
        let was_ready = queue.has_runnable();
        queue.push(task, first);
        Ok(!was_ready && queue.has_runnable())
      },
      | None => Err(task),
    });
    match refused {
      | Ok(true) => self.notify(),
      | Ok(false) => {},
      | Err(task) => drop(task),
    }
  }

  /// Inserts a failed child's notice at its place among the guardian's turns.
  pub(crate) fn enqueue_user_failure(&self, task: ManualTask<C>) -> Option<ManualTask<C>> {
    self.tasks.with(|tasks| match tasks {
      | Some(queue) => {
        queue.insert_user_task(task, self.user_guardian);
        None
      },
      | None => Some(task),
    })
  }

  /// Puts a top-level child's `Supervise` ahead of the normal messages the
  /// user guardian has yet to take, behind the work that precedes the first
  /// of them, as Pekko's system queue goes ahead of the normal one.
  ///
  /// A failure that arrived behind a normal message stays there, so the
  /// `Supervise` goes ahead of it too: the start of the new child keeps its
  /// place before the guardian's normal messages, which a `PoisonPill` among
  /// them would otherwise overtake.
  pub(crate) fn enqueue_user_supervise(&self, task: ManualTask<C>) {
    let refused = self.tasks.with(|tasks| match tasks {
      | Some(queue) => {
        let was_ready = queue.has_runnable();
        let guardian = self.user_guardian;
        let index = match guardian {
          | Some(key) if queue.holds_envelopes_for(key) => {
            queue.tasks.iter().position(|waiting| waiting.is_user_envelope(guardian)).unwrap_or(queue.tasks.len())
          },
          | _ => queue.tasks.len(),
        };
        queue.count_in(&task);
        queue.tasks.insert(index, task);
        Ok(!was_ready && queue.has_runnable())
      },
      | None => Err(task),
    });
    match refused {
      | Ok(true) => self.notify(),
      | Ok(false) => {},
      | Err(task) => drop(task),
    }
  }

  /// Puts a child's `Supervise` for the system guardian `guardian` ahead of
  /// the normal messages that guardian has yet to take, as Pekko's system
  /// queue goes ahead of the normal one.
  pub(crate) fn enqueue_system_supervise(&self, task: ManualTask<C>, guardian: (u64, u32)) {
    let refused = self.tasks.with(|tasks| match tasks {
      | Some(queue) => {
        let was_ready = queue.has_runnable();
        let index = if queue.holds_envelopes_for(guardian) {
          queue.tasks.iter().position(|waiting| waiting.is_envelope_for(guardian)).unwrap_or(queue.tasks.len())
        } else {
          queue.tasks.len()
        };
        queue.count_in(&task);
        queue.tasks.insert(index, task);
        Ok(!was_ready && queue.has_runnable())
      },
      | None => Err(task),
    });
    match refused {
      | Ok(true) => self.notify(),
      | Ok(false) => {},
      | Err(task) => drop(task),
    }
  }

  /// Takes the first runnable task and reserves the guardian's turn, if needed.
  pub(crate) fn pop(self: &Arc<Self>) -> Option<ReadyTask<C>> {
    let (task, is_user_turn) = self.tasks.with(|tasks| {
      let queue = tasks.as_mut()?;
      let index = queue.runnable_index()?;
      let task = queue.remove(index)?;
      let is_user_turn = task.is_user_turn(self.user_guardian);
      queue.user_busy |= is_user_turn;
      Some((task, is_user_turn))
    })?;
    Some((task, is_user_turn.then(|| UserTurn(Some(Arc::clone(self))))))
  }

  pub(crate) fn has_runnable(&self) -> bool {
    self.tasks.with(|tasks| tasks.as_ref().is_some_and(ManualQueue::has_runnable))
  }

  pub(crate) fn return_run(&self, returned: &AtomicBool) -> bool {
    self.tasks.with(|tasks| {
      let Some(queue) = tasks else { return false };
      let was_ready = queue.has_runnable();
      returned.store(true, Ordering::Relaxed);
      !was_ready && queue.has_runnable()
    })
  }

  fn finish_user_turn(&self) -> bool {
    self.tasks.with(|tasks| {
      let Some(queue) = tasks else { return false };
      let was_ready = queue.has_runnable();
      queue.user_busy = false;
      !was_ready && queue.has_runnable()
    })
  }

  pub(crate) fn notify(&self) {
    if let Some(signal) = &self.signal {
      signal.notify();
    }
  }

  /// Returns whether no task waits.
  pub(crate) fn is_empty(&self) -> bool {
    self.tasks.with(|tasks| tasks.as_ref().is_none_or(|queue| queue.tasks.is_empty()))
  }

  /// Gives a restarting parent's run priority behind earlier `/user` turns.
  pub(crate) fn prioritize_run(&self, mailbox: &Mailbox<C>) {
    self.tasks.with(|tasks| {
      let Some(queue) = tasks.as_mut().filter(|_| !mailbox.is_closed()) else { return };
      let Some(index) = queue.tasks.iter().position(|task| matches!(task, ManualTask::Run(run) if run.is_for(mailbox)))
      else {
        return;
      };
      let first =
        queue.tasks.range(..index).rposition(|task| task.is_user_turn(self.user_guardian)).map_or(0, |i| i + 1);
      if let Some(task) = queue.tasks.remove(index) {
        queue.tasks.insert(first, task);
      }
    });
  }

  /// Takes the runs of `mailbox` that wait, for a mailbox that has closed.
  /// The caller drops them outside the lock.
  ///
  /// The list is searched only when it holds a run of `mailbox`. An actor
  /// usually stops inside its own run, whose reservation is out of the list
  /// while it runs, so most stops find nothing to take and leave the list as
  /// it is without walking it.
  pub(crate) fn take_runs_of(&self, mailbox: &Mailbox<C>) -> Vec<ManualTask<C>> {
    self.tasks.with(|tasks| {
      let mut taken = Vec::new();
      let Some(queue) = tasks else {
        return taken;
      };
      if queue.queued_runs.remove(&mailbox_address(mailbox)).is_none() {
        return taken;
      }
      let tasks = &mut queue.tasks;
      let mut kept = VecDeque::with_capacity(tasks.len());
      for task in tasks.drain(..) {
        match &task {
          | ManualTask::Run(run) if run.is_for(mailbox) => taken.push(task),
          | _ => kept.push_back(task),
        }
      }
      *tasks = kept;
      taken
    })
  }

  /// Takes every task and refuses any later one, for a system that
  /// terminates. The caller drops them outside the lock.
  pub(crate) fn close(&self) -> VecDeque<ManualTask<C>> {
    self.tasks.with(Option::take).map(|queue| queue.tasks).unwrap_or_default()
  }
}

/// Returns the address of `mailbox`, which tells it apart from every other
/// mailbox while a run in the list holds it alive.
fn mailbox_address<C>(mailbox: &Mailbox<C>) -> usize {
  core::ptr::from_ref(mailbox) as usize
}

struct ManualQueue<C> {
  tasks: VecDeque<ManualTask<C>>,
  user_busy: bool,
  /// How many runs of each mailbox the list holds, by the mailbox's
  /// address, so that a closing mailbox without a waiting run is told so
  /// without walking the list.
  queued_runs: BTreeMap<usize, usize>,
  /// How many envelopes the list holds for each recipient, so that a
  /// guardian's `Supervise` finds the guardian's first normal message
  /// without walking a list that holds none.
  queued_envelopes: BTreeMap<(u64, u32), usize>,
  /// The `/user` guardian whose turn the list keeps.
  user_guardian: Option<(u64, u32)>,
  /// How many tasks of the list run in the `/user` turn, so that whether
  /// any task can run is known without walking a list whose front waits
  /// for a busy turn.
  user_turn_tasks: usize,
}

impl<C: MailboxCell> ManualQueue<C> {
  fn new() -> Self {
    Self {
      tasks: VecDeque::new(),
      user_busy: false,
      queued_runs: BTreeMap::new(),
      queued_envelopes: BTreeMap::new(),
      user_guardian: None,
      user_turn_tasks: 0,
    }
  }

  /// Puts `task` at the front of the list when `first` holds, at the back
  /// otherwise.
  fn push(&mut self, task: ManualTask<C>, first: bool) {
    self.count_in(&task);
    if first {
      self.tasks.push_front(task);
    } else {
      self.tasks.push_back(task);
    }
  }

  /// Takes the task at `index` out of the list.
  fn remove(&mut self, index: usize) -> Option<ManualTask<C>> {
    let task = self.tasks.remove(index)?;
    if task.is_user_turn(self.user_guardian) {
      self.user_turn_tasks -= 1;
    }
    match &task {
      | ManualTask::Run(run) => Self::count_out(&mut self.queued_runs, run.mailbox_address()),
      | ManualTask::Envelope(envelope) => {
        if let Some(recipient) = envelope.recipient() {
          Self::count_out(&mut self.queued_envelopes, recipient.key());
        }
      },
      | _ => {},
    }
    Some(task)
  }

  fn count_out<K: Ord>(counts: &mut BTreeMap<K, usize>, key: K) {
    if let Some(count) = counts.get_mut(&key) {
      *count -= 1;
      if *count == 0 {
        counts.remove(&key);
      }
    }
  }

  fn count_in(&mut self, task: &ManualTask<C>) {
    if task.is_user_turn(self.user_guardian) {
      self.user_turn_tasks += 1;
    }
    match task {
      | ManualTask::Run(run) => *self.queued_runs.entry(run.mailbox_address()).or_insert(0) += 1,
      | ManualTask::Envelope(envelope) => {
        if let Some(recipient) = envelope.recipient() {
          *self.queued_envelopes.entry(recipient.key()).or_insert(0) += 1;
        }
      },
      | _ => {},
    }
  }

  fn holds_envelopes_for(&self, guardian: (u64, u32)) -> bool {
    self.queued_envelopes.contains_key(&guardian)
  }

  /// Returns whether the first task can be taken now.
  fn front_is_runnable(&self) -> bool {
    self
      .tasks
      .front()
      .is_some_and(|first| !first.is_user_turn(self.user_guardian) || (!self.user_busy && first.is_ready()))
  }

  /// Returns whether any task can be taken now, without walking the list.
  fn has_runnable(&self) -> bool {
    self.front_is_runnable() || self.tasks.len() > self.user_turn_tasks
  }

  fn insert_user_task(&mut self, task: ManualTask<C>, guardian: Option<(u64, u32)>) {
    let index = self.tasks.iter().rposition(|waiting| waiting.is_user_turn(guardian)).map_or(0, |i| i + 1);
    self.count_in(&task);
    self.tasks.insert(index, task);
  }

  fn runnable_index(&self) -> Option<usize> {
    if self.front_is_runnable() {
      Some(0)
    } else if self.tasks.len() > self.user_turn_tasks {
      self.tasks.iter().position(|task| !task.is_user_turn(self.user_guardian))
    } else {
      None
    }
  }
}

pub(crate) type ReadyTask<C> = (ManualTask<C>, Option<UserTurn<C>>);

/// Keeps a nested drive from taking a second /user turn while this one runs.
pub(crate) struct UserTurn<C: MailboxCell>(Option<Arc<ManualExecutor<C>>>);

impl<C: MailboxCell> UserTurn<C> {
  pub(crate) fn finish(mut self) -> bool {
    self.0.take().is_some_and(|manual| manual.finish_user_turn())
  }
}

impl<C: MailboxCell> Drop for UserTurn<C> {
  fn drop(&mut self) {
    if let Some(manual) = self.0.take() {
      manual.finish_user_turn();
    }
  }
}
