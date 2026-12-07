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
use alloc::vec::Vec;

use fraktor_actor_port::DispatcherExecutor;

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::kernel::sync::Arc;

/// Lets the next refusal be reported once the one being reported is, also
/// when its report unwinds.
struct ReportDone<'a>(&'a AtomicBool);

impl Drop for ReportDone<'_> {
  fn drop(&mut self) {
    self.0.store(false, Ordering::Release);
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
pub(crate) struct DispatcherPool {
  executors: spin::Mutex<Vec<Option<Arc<dyn DispatcherExecutor>>>>,
  /// The tickets of each slot that found no runnable task, though the list
  /// held tasks of the slot (a turn of the guardian waiting for the one that
  /// runs). They are handed over again once the list changes, so that every
  /// task keeps a ticket.
  parked: spin::Mutex<Vec<usize>>,
  /// The number of tickets kept in `parked`, so that a run that ends with
  /// none kept does not walk the slots.
  parked_total: AtomicUsize,
  /// Set while a refusal is reported, so that a refusal met while it is
  /// published is not published again.
  reporting: AtomicBool,
  default_slot: Option<usize>,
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
    let parked = spin::Mutex::new(alloc::vec![0; executors.len()]);
    Self {
      executors: spin::Mutex::new(executors.into_iter().map(Some).collect()),
      parked,
      parked_total: AtomicUsize::new(0),
      reporting: AtomicBool::new(false),
      default_slot,
      ticket,
      rejected,
    }
  }

  /// Reports a task an executor refused twice, as Pekko publishes
  /// `"registerForExecution was rejected twice!"` (I15).
  pub(crate) fn report_rejection(&self) {
    if self.reporting.swap(true, Ordering::AcqRel) {
      return;
    }
    let _done = ReportDone(&self.reporting);
    (self.rejected)();
  }

  /// Keeps a ticket of `slot` that found nothing it could run.
  pub(crate) fn park(&self, slot: usize) {
    if let Some(count) = self.parked.lock().get_mut(slot) {
      *count += 1;
      self.parked_total.fetch_add(1, Ordering::AcqRel);
    }
  }

  /// Returns the slots that keep a ticket, without walking the slots when
  /// none does.
  pub(crate) fn parked_slots(&self) -> Vec<usize> {
    if self.parked_total.load(Ordering::Acquire) == 0 {
      return Vec::new();
    }
    let parked = self.parked.lock();
    parked.iter().enumerate().filter(|(_, count)| **count > 0).map(|(slot, _)| slot).collect()
  }

  /// Takes one ticket kept for `slot`, returning whether there was one.
  pub(crate) fn unpark(&self, slot: usize) -> bool {
    let mut parked = self.parked.lock();
    match parked.get_mut(slot) {
      | Some(count) if *count > 0 => {
        *count -= 1;
        self.parked_total.fetch_sub(1, Ordering::AcqRel);
        true
      },
      | _ => false,
    }
  }

  /// Returns the slot of the executor that runs the work of no mailbox.
  pub(crate) const fn default_slot(&self) -> Option<usize> {
    self.default_slot
  }

  /// Adds `executor` and returns its slot, as for a pinned actor.
  pub(crate) fn add(&self, executor: Arc<dyn DispatcherExecutor>) -> usize {
    let mut executors = self.executors.lock();
    executors.push(Some(executor));
    self.parked.lock().push(0);
    executors.len() - 1
  }

  /// Removes the executor of `slot` and shuts it down, as when a pinned
  /// actor stops.
  pub(crate) fn remove(&self, slot: usize) {
    let removed = self.executors.lock().get_mut(slot).and_then(Option::take);
    if let Some(executor) = removed {
      executor.shutdown();
    }
  }

  /// Hands the executor of `slot` a ticket, and tries once more when it
  /// refuses it, as `Dispatcher.registerForExecution` does. Returns `false`
  /// when it refused both, or `slot` has no executor.
  pub(crate) fn dispatch(&self, slot: usize) -> bool {
    let executor = self.executors.lock().get(slot).cloned().flatten();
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

  /// Shuts every executor down, for a system that terminates. The tasks
  /// they already took still run.
  pub(crate) fn shutdown(&self) {
    let executors: Vec<_> = self.executors.lock().iter().flatten().cloned().collect();
    executors.iter().for_each(|executor| executor.shutdown());
  }
}
