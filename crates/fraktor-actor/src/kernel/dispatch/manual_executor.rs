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

use alloc::collections::VecDeque;
use alloc::vec::Vec;

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::kernel::dispatch::Mailbox;
use crate::kernel::dispatch::MailboxCell;
use crate::kernel::dispatch::ManualTask;
use crate::kernel::dispatch::WakeSignal;
use crate::kernel::sync::Arc;
use crate::kernel::sync::LockCell;
use crate::kernel::sync::LockFactory;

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
}

impl<C: MailboxCell> ManualExecutor<C> {
  /// Creates an empty dispatcher for the system whose shard key is `key`.
  /// `signal`, when given, is raised whenever the list of work stops being
  /// empty.
  pub(crate) fn new(key: usize, signal: Option<Arc<dyn WakeSignal>>, locks: &dyn LockFactory) -> Self {
    Self {
      tasks: LockCell::new(locks.new_lock(), Some(ManualQueue { tasks: VecDeque::new(), user_busy: false })),
      user_guardian: None,
      signal,
      key,
      pending_dwms: AtomicUsize::new(0),
    }
  }

  pub(crate) fn with_user_guardian(mut self, guardian: (u64, u32)) -> Self {
    self.user_guardian = Some(guardian);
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
        let was_ready = queue.runnable_index(self.user_guardian).is_some();
        if first {
          queue.tasks.push_front(task);
        } else {
          queue.tasks.push_back(task);
        }
        Ok(!was_ready && queue.runnable_index(self.user_guardian).is_some())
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

  /// Takes the first runnable task and reserves the guardian's turn, if needed.
  pub(crate) fn pop(self: &Arc<Self>) -> Option<ReadyTask<C>> {
    let (task, is_user_turn) = self.tasks.with(|tasks| {
      let queue = tasks.as_mut()?;
      let index = queue.runnable_index(self.user_guardian)?;
      let task = queue.tasks.remove(index)?;
      let is_user_turn = task.is_user_turn(self.user_guardian);
      queue.user_busy |= is_user_turn;
      Some((task, is_user_turn))
    })?;
    Some((task, is_user_turn.then(|| UserTurn(Some(Arc::clone(self))))))
  }

  pub(crate) fn has_runnable(&self) -> bool {
    self.tasks.with(|tasks| tasks.as_ref().is_some_and(|queue| queue.runnable_index(self.user_guardian).is_some()))
  }

  pub(crate) fn return_run(&self, returned: &AtomicBool) -> bool {
    self.update_readiness(|_| returned.store(true, Ordering::Relaxed))
  }

  fn finish_user_turn(&self) -> bool {
    self.update_readiness(|queue| queue.user_busy = false)
  }

  fn update_readiness(&self, update: impl FnOnce(&mut ManualQueue<C>)) -> bool {
    self.tasks.with(|tasks| {
      let Some(queue) = tasks else { return false };
      let was_ready = queue.runnable_index(self.user_guardian).is_some();
      update(queue);
      !was_ready && queue.runnable_index(self.user_guardian).is_some()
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
  pub(crate) fn take_runs_of(&self, mailbox: &Mailbox<C>) -> Vec<ManualTask<C>> {
    self.tasks.with(|tasks| {
      let mut taken = Vec::new();
      let Some(queue) = tasks else {
        return taken;
      };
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

struct ManualQueue<C> {
  tasks: VecDeque<ManualTask<C>>,
  user_busy: bool,
}

impl<C> ManualQueue<C> {
  fn insert_user_task(&mut self, task: ManualTask<C>, guardian: Option<(u64, u32)>) {
    let index = self.tasks.iter().rposition(|waiting| waiting.is_user_turn(guardian)).map_or(0, |i| i + 1);
    self.tasks.insert(index, task);
  }

  fn runnable_index(&self, guardian: Option<(u64, u32)>) -> Option<usize> {
    let first = self.tasks.front()?;
    if !first.is_user_turn(guardian) || (!self.user_busy && first.is_ready()) {
      Some(0)
    } else {
      self.tasks.iter().position(|task| !task.is_user_turn(guardian))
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
