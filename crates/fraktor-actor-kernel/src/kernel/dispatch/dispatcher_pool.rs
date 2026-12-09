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

//! The executors of the dispatchers of a system whose mailboxes run on pools.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use fraktor_actor_port::{DispatcherExecutor, RejectedExecution};

use portable_atomic::{AtomicUsize, Ordering};

use super::execution_context_executor::ExecutionContextExecutor;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "dispatcher_pool_test.rs"]
mod tests;

/// The value that names no execution context, under the contract of
/// `ExecutionHost::context_id` and `ShardBoundary::reentry_context_id`.
const NO_CONTEXT: usize = usize::MAX;

/// Removes the calling context from `reporting` once its publication ends,
/// also when the report unwinds.
struct ReportDone<'a> {
  reporting: &'a LockCell<Vec<usize>>,
  context: usize,
}

impl Drop for ReportDone<'_> {
  fn drop(&mut self) {
    self.reporting.with(|reporting| {
      if let Some(at) = reporting.iter().position(|context| *context == self.context) {
        reporting.swap_remove(at);
      }
    });
  }
}

/// Keeps the ticket of `slot` among the parked ones when handing it to its
/// executor unwinds, so that the task it was made for keeps a ticket and
/// runs once the list changes.
struct ParkOnUnwind<'a> {
  pool: &'a DispatcherPool,
  slot: Option<usize>,
}

impl Drop for ParkOnUnwind<'_> {
  fn drop(&mut self) {
    if let Some(slot) = self.slot {
      self.pool.park(slot);
    }
  }
}

/// The executors of a pool by slot, and the tickets each slot keeps. Both
/// are behind one lock, so that a ticket is kept only while its slot has an
/// executor: a slot that leaves takes its tickets with it in the same step,
/// and a ticket kept after that finds no executor and is not kept (#1565).
struct Slots {
  executors: BTreeMap<usize, Arc<dyn DispatcherExecutor>>,
  /// The tickets of each slot that found no runnable task. A slot with none
  /// kept has no entry.
  parked: BTreeMap<usize, usize>,
}

/// A piece of work a pool runs: it takes the permit of the system and runs
/// one task of the dispatcher it was handed for.
pub(crate) type Ticket = Box<dyn FnOnce() + Send>;

/// The executors of a system's dispatchers, by slot, and how to make the
/// work each of them runs (#256, stage 5a of #234).
///
/// The tasks stay in the system's [`ManualExecutor`](super::ManualExecutor),
/// which keeps their order; each executor is handed a ticket per task, and
/// the ticket runs the first runnable task of its dispatcher under the
/// system's permit. Pekko hands the mailbox itself to the executor
/// (`Dispatcher.registerForExecution`); 5a keeps the permit, so the order of
/// the queue still decides which task runs next.
///
/// A slot is never given to a second executor: a pinned actor's executor
/// leaves the table when the actor stops, and the next pinned actor gets a
/// new slot. The table therefore holds the executors that run, however many
/// pinned actors came and went (#1565), and a ticket made for a removed slot
/// can never run the work of another executor.
pub(crate) struct DispatcherPool {
  /// The executors, and the tickets that found no runnable task though the
  /// list held tasks of their slot (a turn of the guardian waiting for the
  /// one that runs). Those are handed over again once the list changes, so
  /// that every task keeps a ticket.
  slots: LockCell<Slots>,
  /// The slot the next added executor gets.
  next_slot: AtomicUsize,
  /// The number of tickets kept, so that a run that ends with none kept does
  /// not take the lock. It changes only under the lock.
  parked_total: AtomicUsize,
  /// Execution contexts currently reporting a refusal, so nested refusals on
  /// the same context are not re-published while independent contexts report
  /// concurrently (C6).
  reporting: LockCell<Vec<usize>>,
  default_slot: Option<usize>,
  /// Set when `default_slot` is backed by a `BootstrapSetup`
  /// [`ExecutionContextExecutor`], so internal tasks can detect whether they
  /// are running inline inside its outer `execute` loop on the calling thread
  /// while still allowing async execution contexts to run off-thread (#1229).
  default_execution_context: LockCell<Option<Arc<ExecutionContextExecutor>>>,
  ticket: Box<dyn Fn(usize) -> Ticket + Send + Sync>,
  rejected: Box<dyn Fn() + Send + Sync>,
}

impl DispatcherPool {
  /// A pool of `executors`, whose slot `default_slot` runs the work that
  /// belongs to no mailbox, handing each the tickets `ticket` makes, and
  /// reporting through `rejected` a task an executor refused twice.
  pub(crate) fn new(
    executors: Vec<Arc<dyn DispatcherExecutor>>,
    default_slot: Option<usize>,
    ticket: Box<dyn Fn(usize) -> Ticket + Send + Sync>,
    rejected: Box<dyn Fn() + Send + Sync>,
  ) -> Self {
    let next_slot = AtomicUsize::new(executors.len());
    let slots = Slots { executors: executors.into_iter().enumerate().collect(), parked: BTreeMap::new() };
    Self {
      slots: LockCell::new(SpinLockFactory.new_lock(), "DispatcherPool::slots", slots),
      next_slot,
      parked_total: AtomicUsize::new(0),
      reporting: LockCell::new(SpinLockFactory.new_lock(), "DispatcherPool::reporting", Vec::new()),
      default_slot,
      default_execution_context: LockCell::new(
        SpinLockFactory.new_lock(),
        "DispatcherPool::default_execution_context",
        None,
      ),
      ticket,
      rejected,
    }
  }

  /// Reports a task an executor refused twice, as Pekko publishes
  /// `"registerForExecution was rejected twice!"` (I15).
  pub(crate) fn report_rejection(&self) {
    (self.rejected)();
  }

  /// Runs `publish` unless a report of a refusal is being published already
  /// on the calling execution context (#1564, C6).
  ///
  /// Keyed per execution context ID (mirroring `DispatchFailureReporting`), so
  /// a nested refusal on the same context is suppressed while an independent
  /// refusal on another thread/context is still reported.
  pub(crate) fn publish_once(&self, publish: impl FnOnce()) {
    self.publish_once_on(crate::kernel::execution_host::context_id(), publish);
  }

  fn publish_once_on(&self, context: Option<usize>, publish: impl FnOnce()) {
    let Some(context) = context.filter(|context| *context != NO_CONTEXT) else {
      publish();
      return;
    };
    let entered = self.reporting.with(|reporting| {
      if reporting.contains(&context) {
        return false;
      }
      reporting.push(context);
      true
    });
    if !entered {
      return;
    }
    let _done = ReportDone { reporting: &self.reporting, context };
    publish();
  }

  /// Keeps a ticket of `slot` that found nothing it could run.
  pub(crate) fn park(&self, slot: usize) {
    let parked_total = &self.parked_total;
    self.slots.with(|slots| {
      if slots.executors.contains_key(&slot) {
        *slots.parked.entry(slot).or_insert(0) += 1;
        parked_total.fetch_add(1, Ordering::AcqRel);
      }
    });
  }

  /// Returns each slot that keeps a ticket together with its parked count,
  /// without walking the slots when none does.
  pub(crate) fn parked_counts(&self) -> Vec<(usize, usize)> {
    if self.parked_total.load(Ordering::Acquire) == 0 {
      return Vec::new();
    }
    self.slots.with(|slots| slots.parked.iter().map(|(&slot, &count)| (slot, count)).collect())
  }

  /// Takes one ticket kept for `slot`, returning whether there was one.
  pub(crate) fn unpark(&self, slot: usize) -> bool {
    let parked_total = &self.parked_total;
    self.slots.with(|slots| {
      let Some(count) = slots.parked.get_mut(&slot) else {
        return false;
      };
      *count -= 1;
      if *count == 0 {
        slots.parked.remove(&slot);
      }
      parked_total.fetch_sub(1, Ordering::AcqRel);
      true
    })
  }

  /// Returns the slot of the executor that runs the work of no mailbox.
  pub(crate) fn default_slot(&self) -> Option<usize> {
    self.default_slot
  }

  /// Adds `executor` and returns its slot, as for a pinned actor.
  pub(crate) fn add(&self, executor: Arc<dyn DispatcherExecutor>) -> usize {
    let slot = self.next_slot.fetch_add(1, Ordering::AcqRel);
    let previous = self.slots.with(|slots| slots.executors.insert(slot, executor));
    drop(previous);
    slot
  }

  /// Removes the executor of `slot` and shuts it down, as when a pinned
  /// actor stops.
  ///
  /// The tickets kept for the slot go with it: the actor's mailbox has
  /// closed, so they have nothing left to run.
  pub(crate) fn remove(&self, slot: usize) {
    let parked_total = &self.parked_total;
    let removed = self.slots.with(|slots| {
      if let Some(kept) = slots.parked.remove(&slot) {
        parked_total.fetch_sub(kept, Ordering::AcqRel);
      }
      slots.executors.remove(&slot)
    });
    if let Some(executor) = removed {
      executor.shutdown();
    }
  }

  /// Hands the executor of `slot` a ticket, and tries once more when it
  /// refuses it, as `Dispatcher.registerForExecution` does. Returns `false`
  /// when it refused both, or `slot` has no executor.
  pub(crate) fn dispatch(&self, slot: usize) -> bool {
    let executor = self.slots.with(|slots| slots.executors.get(&slot).cloned());
    let Some(executor) = executor else {
      return false;
    };
    let mut unwinding = ParkOnUnwind { pool: self, slot: Some(slot) };
    let accepted = match executor.execute((self.ticket)(slot)) {
      | Ok(()) => true,
      | Err(refused) => executor.execute(refused.into_task()).is_ok(),
    };
    unwinding.slot = None;
    accepted
  }

  /// Records the `BootstrapSetup` [`ExecutionContextExecutor`] backing
  /// `default_slot` so internal tasks can tell an inline nested execution on
  /// the caller's thread apart from an off-thread async execution (#1229).
  pub(crate) fn set_default_execution_context(&self, context: Arc<ExecutionContextExecutor>) {
    let previous = self.default_execution_context.with(|slot| slot.replace(context));
    drop(previous);
  }

  /// Returns whether the current execution context is inside the
  /// `BootstrapSetup` [`ExecutionContextExecutor`]'s outer handing loop.
  pub(crate) fn is_default_handing_on_current_context(&self) -> bool {
    let context = self.default_execution_context.with(|slot| match slot {
      | Some(ctx) => Some(Arc::clone(ctx)),
      | None => None,
    });
    context.is_some_and(|context| context.is_handing_on_current_context())
  }

  /// Returns the executor of `default_slot`, when the pool has one.
  pub(crate) fn default_executor(&self) -> Option<Arc<dyn DispatcherExecutor>> {
    let slot = self.default_slot?;
    self.slots.with(|slots| slots.executors.get(&slot).cloned())
  }

  /// Hands `task` directly to the executor of `default_slot`, without taking
  /// the system's permit first, as Pekko's `internalDispatcher` runs
  /// `CoordinatedShutdown` continuations (`CoordinatedShutdown.scala:717`).
  ///
  /// # Errors
  ///
  /// Returns `task` inside [`RejectedExecution`] when no default pool
  /// executor exists or the executor has shut down.
  pub(crate) fn execute_default(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution> {
    let Some(slot) = self.default_slot else {
      return Err(RejectedExecution::new(task));
    };
    let executor = self.slots.with(|slots| slots.executors.get(&slot).cloned());
    match executor {
      | Some(executor) => executor.execute(task),
      | None => Err(RejectedExecution::new(task)),
    }
  }

  /// Shuts every executor down, for a system that terminates. The tasks
  /// they already took still run.
  pub(crate) fn shutdown(&self) {
    let executors: Vec<_> = self.slots.with(|slots| slots.executors.values().cloned().collect());
    executors.iter().for_each(|executor| executor.shutdown());
  }
}
