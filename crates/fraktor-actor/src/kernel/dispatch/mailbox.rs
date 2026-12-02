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

//! The mailbox of one actor.

use alloc::{boxed::Box, collections::VecDeque, vec::Vec};
use core::mem;

use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::{
  actor_ref::ActorRef,
  dispatch::{
    mailbox_status::MailboxStatus, MailboxCell, MailboxRun, ManualExecutor, ManualTask, MessageQueue, Next, RunLimits,
    SystemMessage, Throughput,
  },
  message::Envelope,
  sync::{Arc, LockCell, LockFactory, Weak},
};

#[cfg(test)]
#[path = "mailbox_test.rs"]
mod tests;

/// The mailbox of one actor: its status, the gate, its queue of normal
/// messages, its queue of system messages, and the actor itself.
///
/// Mirrors `org.apache.pekko.dispatch.Mailbox`.
/// The behaviour of the status and of scheduling is the fixed mailbox of
/// `specs/mailbox_scheduling.qnt`.
///
/// **The gate.** The mailbox, not its queue, knows whether it is closed, and
/// its gate also guards the queue of system messages. A mailbox of a
/// balancing team shares its queue with the team: a sender puts the message
/// on the shared queue without looking at the gate, and closing leaves the
/// shared queue to the rest of the team (Pekko's
/// `BalancingDispatcher.scala:75-89` and `:106-109`).
///
/// **Scheduling.** [`try_schedule`](Self::try_schedule) reads whether a run
/// would have work, then sets the scheduled bit with one `fetch_or`; only the
/// caller that turned the bit on gets the [`MailboxRun`] to hand to the pool.
/// Every path reserves this way: a sender, a sender of a system message, and
/// the end of a run.
///
/// **The way back.** A mailbox of an actor knows the dispatcher that runs it
/// only through a `Weak`, the one edge out of the mailbox.
// The gate keeps a closed mailbox from accepting new messages while allowing a
// shared queue to outlive one mailbox.
// It is a choice inside what Pekko allows, not a promise to users, so it is
// written here and not in the rustdoc (docs/decisions/pekko-semantics-first.md):
// a sender looks at the closed bit and enqueues inside the gate's lock, and
// `close` closes and drains inside the same lock. A mailbox with a queue of
// its own takes the gate and then the queue's lock; nothing takes them the
// other way round. Nothing that runs inside the gate is user code: queues
// classify an envelope before the gate is taken (invariant I16).
pub(crate) struct Mailbox<C> {
  status: MailboxStatus,
  processing: AtomicBool,
  gate: LockCell<VecDeque<SystemMessage>>,
  queue: Arc<dyn MessageQueue>,
  shares_queue: bool,
  is_logger_queue: bool,
  cell: LockCell<Option<Box<C>>>,
  limits: RunLimits,
  executor: Weak<ManualExecutor<C>>,
  refused_route: Arc<dyn Fn(Envelope) + Send + Sync>,
  refused_system_route: Option<Arc<dyn Fn(SystemMessage, ActorRef) + Send + Sync>>,
}

impl<C: MailboxCell> Mailbox<C> {
  /// Creates the mailbox of an actor that `executor` runs, with a queue of its
  /// own and its slot still empty: the actor goes in once it has been built.
  ///
  /// `refused_route` is the route an envelope this mailbox turns away
  /// takes, run on the sender's thread with the refused envelope (which
  /// names its recipient). It is required at creation, so a mailbox
  /// without one cannot be built: the system's executor passes the dead
  /// letter route when it spawns the actor, as Pekko's stopped actor is
  /// reached through the dead letter mailbox whose `enqueue` sends to
  /// `deadLetters` on the sender's thread.
  pub(crate) fn for_actor(
    queue: Arc<dyn MessageQueue>,
    limits: RunLimits,
    locks: &dyn LockFactory,
    executor: Weak<ManualExecutor<C>>,
    refused_route: Arc<dyn Fn(Envelope) + Send + Sync>,
  ) -> Self {
    Self::with_queue(None, queue, false, limits, locks, executor, refused_route)
  }

  fn with_queue(
    cell: Option<Box<C>>,
    queue: Arc<dyn MessageQueue>,
    shares_queue: bool,
    limits: RunLimits,
    locks: &dyn LockFactory,
    executor: Weak<ManualExecutor<C>>,
    refused_route: Arc<dyn Fn(Envelope) + Send + Sync>,
  ) -> Self {
    Self {
      status: MailboxStatus::new(),
      processing: AtomicBool::new(false),
      gate: LockCell::new(locks.new_lock(), VecDeque::new()),
      queue,
      shares_queue,
      is_logger_queue: false,
      cell: LockCell::new(locks.new_lock(), cell),
      limits,
      executor,
      refused_route,
      refused_system_route: None,
    }
  }

  /// Installs the route that handles a system message this mailbox turns away
  /// once closed, run on the sender's thread.
  pub(crate) fn with_refused_system_route(mut self, route: Arc<dyn Fn(SystemMessage, ActorRef) + Send + Sync>) -> Self {
    self.refused_system_route = Some(route);
    self
  }

  /// Runs the refused route on this (the sender's) thread. The route is
  /// called through the reference the mailbox holds, so a routing clones
  /// no handle and walks no way back.
  pub(crate) fn route_refused(&self, envelope: Envelope) {
    (self.refused_route)(envelope);
  }

  /// Runs the refused system-message route on this (the sender's) thread when
  /// the mailbox is closed.
  pub(crate) fn route_refused_system(&self, message: SystemMessage, recipient: ActorRef) {
    if let Some(route) = &self.refused_system_route {
      route(message, recipient);
    }
  }

  /// Puts a normal message on the queue and, when this send wins the
  /// scheduled bit, hands the run to the dispatcher (Pekko's
  /// `dispatcher.dispatch`: `enqueue` then `registerForExecution`).
  ///
  /// # Errors
  ///
  /// Hands the envelope back when [`enqueue`](Self::enqueue) does.
  pub(crate) fn send(mailbox: &Arc<Self>, envelope: Envelope) -> Result<(), Envelope> {
    mailbox.enqueue(envelope)?;
    Self::schedule(mailbox);
    Ok(())
  }

  /// Puts a system message on the system queue and, when this send wins the
  /// scheduled bit, hands the run to the dispatcher (Pekko's
  /// `systemDispatch`).
  ///
  /// # Errors
  ///
  /// Hands the message back when [`system_enqueue`](Self::system_enqueue)
  /// does.
  pub(crate) fn system_send(mailbox: &Arc<Self>, message: SystemMessage) -> Result<(), SystemMessage> {
    mailbox.system_enqueue(message)?;
    Self::schedule(mailbox);
    Ok(())
  }

  /// Puts `envelopes` ahead of every queued message, keeping their order, and
  /// schedules the mailbox (`unstashAll`'s `enqueueFirst`).
  ///
  /// # Errors
  ///
  /// Hands the envelopes back when the mailbox is closed or its queue cannot
  /// put them first.
  pub(crate) fn send_first(mailbox: &Arc<Self>, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    let status = &mailbox.status;
    let queue = &mailbox.queue;
    let attempted = envelopes.len();
    let result =
      mailbox.gate.with(|_| if status.is_closed() { Err(envelopes) } else { queue.enqueue_first(envelopes) });
    let should_schedule = match &result {
      | Ok(()) => true,
      | Err(refused) => refused.len() < attempted,
    };
    if should_schedule {
      Self::schedule(mailbox);
    }
    result
  }

  /// Reserves the mailbox and, when this call wins, hands the run to the
  /// dispatcher.
  pub(crate) fn schedule(mailbox: &Arc<Self>) {
    if let Some(run) = Self::try_schedule(mailbox) {
      mailbox.hand_over(ManualTask::Run(run));
    }
  }

  /// Hands `task` to the dispatcher of this mailbox. Without one (the system
  /// is gone), the task is dropped here, outside every lock.
  pub(crate) fn hand_over(&self, task: ManualTask<C>) {
    if let Some(executor) = self.executor() {
      executor.submit(task);
    }
  }

  /// Returns the dispatcher of this mailbox, while its system is alive. The
  /// only place that follows the way back.
  pub(crate) fn executor(&self) -> Option<Arc<ManualExecutor<C>>> {
    // syn-check: allow(tests-location) -- 所有権モデルの条件1の数え上げ（設計 §11.11.7、オーナーの許可
    // 2026-11-27、元帥の項目472）
    #[cfg(test)]
    crate::kernel::sync::counts::count_upgrade();
    self.executor.upgrade()
  }

  /// Puts a normal message on the queue.
  ///
  /// # Errors
  ///
  /// Hands the envelope back when the mailbox has a queue of its own and is
  /// closed, or when a bounded queue is full. The caller sends it to dead
  /// letters.
  pub(crate) fn enqueue(&self, envelope: Envelope) -> Result<(), Envelope> {
    if self.shares_queue {
      return self.queue.enqueue(envelope);
    }
    // The queue may run a function the user gave it; it runs here, before
    // the gate is taken, and a panic in it drops the envelope outside every
    // lock (invariant I16).
    let envelope = self.queue.classify(envelope);
    let status = &self.status;
    let queue = &self.queue;
    self
      .gate
      .with(|_| if status.is_closed() { Err(envelope.into_envelope()) } else { queue.enqueue_classified(envelope) })
  }

  /// Puts a system message on the system queue and raises the "has system
  /// messages" flag, both inside the gate, so that nobody who looks at the
  /// queue sees the message before the flag.
  ///
  /// # Errors
  ///
  /// Hands the message back when the mailbox is closed. The caller sends it
  /// to dead letters, which answer a `Watch` with a `DeathWatchNotification`
  /// (Pekko's `Mailbox.systemEnqueue`, invariant I12).
  pub(crate) fn system_enqueue(&self, message: SystemMessage) -> Result<(), SystemMessage> {
    let status = &self.status;
    self.gate.with(|system| {
      if status.is_closed() {
        Err(message)
      } else {
        system.push_back(message);
        status.raise_system_flag();
        Ok(())
      }
    })
  }

  /// Reserves the mailbox for a run, in two steps: reads whether a run would
  /// have work, then sets the scheduled bit with one `fetch_or`. Returns the
  /// run when this call turned the bit on in an open mailbox; the caller hands
  /// it to the pool. Pekko's `registerForExecution` up to `execute`.
  ///
  /// Between the two steps the work may be handled by the run that is still
  /// going, so the run returned may find nothing to do. Pekko has the same
  /// empty run, and the user never sees it.
  pub(crate) fn try_schedule(mailbox: &Arc<Self>) -> Option<MailboxRun<C>> {
    if mailbox.reserve() {
      // syn-check: allow(tests-location) -- 所有権モデルの条件1の数え上げ（設計 §11.11.7、オーナーの許可
      // 2026-11-27、元帥の項目472）
      #[cfg(test)]
      crate::kernel::sync::counts::count_run();
      Some(MailboxRun::new(Arc::clone(mailbox)))
    } else {
      None
    }
  }

  pub(crate) fn reserve(&self) -> bool {
    self.can_be_scheduled() && self.status.set_as_scheduled()
  }

  // Reads what the queues hold, not the flag: the flag may stay up after its
  // message has been handled, and reading it would reserve runs with nothing
  // to do. The system queue is read only when the normal queue gives no work.
  // The status is read once, and a queue is read only when the status leaves
  // it a say: never for a closed mailbox, and only the system queue for a
  // suspended one.
  fn can_be_scheduled(&self) -> bool {
    self.status.can_be_scheduled(|| self.queue.has_messages(), || self.has_queued_system_messages())
  }

  fn has_queued_system_messages(&self) -> bool {
    self.gate.with(|system| !system.is_empty())
  }

  /// Adds one to the suspend count and returns whether the mailbox was not
  /// suspended before. Only the thread that runs the actor calls it; a suspend
  /// from outside is a [`SystemMessage::Suspend`] (invariant I4).
  pub(crate) fn suspend(&self) -> bool {
    self.status.suspend()
  }

  /// Takes one from the suspend count, stopping at zero, and returns whether
  /// the mailbox is no longer suspended. Only the thread that runs the actor
  /// calls it.
  pub(crate) fn resume(&self) -> bool {
    self.status.resume()
  }

  /// Marks whether this mailbox is backed by a logger queue whose drained
  /// messages flush to the event sink on close instead of dead letters.
  pub(crate) fn with_logger_queue(mut self, is_logger_queue: bool) -> Self {
    self.is_logger_queue = is_logger_queue;
    self
  }

  /// Returns whether this mailbox is backed by a logger queue.
  pub(crate) fn is_logger_queue(&self) -> bool {
    self.is_logger_queue
  }

  /// Closes the mailbox and returns what it held: the normal messages (none
  /// when the queue is shared) and the system messages, in order. The caller
  /// sends both to dead letters, after this returns and outside every lock.
  /// Closing a closed mailbox returns nothing.
  pub(crate) fn close(&self) -> (Vec<Envelope>, Vec<SystemMessage>) {
    // Draining inside the gate means that nobody sees the mailbox closed
    // with messages still in its own queue, and that a second `close` cannot
    // return before the first has taken everything. Nothing is dropped
    // inside: what was held is moved out and returned.
    let status = &self.status;
    let queue = &self.queue;
    let shares_queue = self.shares_queue;
    let held = self.gate.with(|system| {
      if status.become_closed() {
        let messages = if shares_queue { Vec::new() } else { queue.drain() };
        Some((messages, mem::take(system)))
      } else {
        None
      }
    });
    match held {
      | None => (Vec::new(), Vec::new()),
      | Some((messages, system)) => (messages, Vec::from(system)),
    }
  }

  /// Returns whether the suspend count is above zero (Pekko's
  /// `isSuspended`).
  pub(crate) fn is_suspended(&self) -> bool {
    self.status.is_suspended()
  }

  /// Returns the number of suspends that still wait for an answer.
  pub(crate) fn suspend_count(&self) -> usize {
    self.status.suspend_count()
  }

  /// Returns whether the mailbox is closed.
  pub(crate) fn is_closed(&self) -> bool {
    self.status.is_closed()
  }

  /// Returns whether the queue of normal messages holds a message. For a
  /// shared queue, the messages may be for any member of the team.
  pub(crate) fn has_messages(&self) -> bool {
    self.queue.has_messages()
  }

  /// Returns whether this mailbox is currently scheduled and actively invoking
  /// a normal message (Pekko's `isScheduled && currentMessage != null`).
  pub(crate) fn is_processing_message(&self) -> bool {
    self.status.is_scheduled() && self.processing.load(Ordering::Acquire)
  }

  /// Returns how many normal messages the queue holds.
  pub(crate) fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  /// Takes the actor out for a run. The actor sits in a box, so a run moves
  /// a pointer, not the actor. Panics when it is not there: another
  /// thread is running the same actor, which breaks invariant I1.
  pub(crate) fn take_cell(&self) -> Box<C> {
    self.try_take_cell().expect("two runs of one mailbox at once (invariant I1)")
  }

  /// Takes the actor out, or returns `None` while a run or the executor has
  /// it out, or before it has been built.
  pub(crate) fn try_take_cell(&self) -> Option<Box<C>> {
    self.cell.with(Option::take)
  }

  /// Returns whether the actor is in its slot.
  pub(crate) fn has_cell(&self) -> bool {
    self.cell.with(|slot| slot.is_some())
  }

  /// Reads the actor in its slot, or returns `None` when it is out. `read`
  /// runs inside the slot's lock and must not run user code (invariant I16).
  pub(crate) fn with_cell<R>(&self, read: impl FnOnce(&C) -> R) -> Option<R> {
    self.cell.with(|slot| slot.as_deref().map(read))
  }

  /// Changes the actor in its slot, or returns `None` when it is out.
  /// `change` runs inside the slot's lock and must not run user code
  /// (invariant I16).
  pub(crate) fn with_cell_mut<R>(&self, change: impl FnOnce(&mut C) -> R) -> Option<R> {
    self.cell.with(|slot| slot.as_deref_mut().map(change))
  }

  /// Puts the actor back after a run, before the scheduled bit is cleared.
  pub(crate) fn put_back_cell(&self, cell: Box<C>) {
    let previous = self.cell.with(|slot| slot.replace(cell));
    debug_assert!(previous.is_none(), "the cell was put back twice");
    drop(previous);
  }

  pub(crate) fn set_as_idle(&self) {
    self.status.set_as_idle();
  }

  // A run that unwinds out of the system queue has lowered the flag; raise
  // it again while a message is left, so the next run does not skip it.
  pub(crate) fn raise_system_flag_if_queued(&self) {
    let status = &self.status;
    self.gate.with(|system| {
      if !system.is_empty() {
        status.raise_system_flag();
      }
    });
  }

  /// Moves the waiting system messages into one drain, inside the gate:
  /// the flag comes down as the messages move, so a message that arrives
  /// after the move raises the flag again and waits in the queue for the
  /// next drain. A single waiting message is taken with `pop_front`, so
  /// the queue keeps its capacity for the next message, while the queue
  /// holds at most eight slots: the warmed queue holds four, and one
  /// small growth step doubles it to eight. A single message in a larger
  /// queue moves with the queue as one batch instead, so the large
  /// buffer is released outside the gate once the drain has handled it.
  /// Two or more waiting messages move with the queue as one batch. A
  /// closed mailbox hands nothing over.
  fn take_system_batch(&self) -> SystemBatch {
    const MAX_REUSED_CAPACITY: usize = 8;
    let status = &self.status;
    self.gate.with(|system| {
      if status.is_closed() {
        SystemBatch::Empty
      } else {
        status.clear_system_flag();
        match system.len() {
          | 0 => SystemBatch::Empty,
          | 1 if system.capacity() <= MAX_REUSED_CAPACITY => SystemBatch::Single(system.pop_front()),
          | _ => SystemBatch::Batch(mem::take(system)),
        }
      }
    })
  }

  /// Puts an acquired batch's unhandled tail back ahead of what the queue
  /// has gathered since the batch was taken, keeping the tail's order,
  /// and raises the flag while anything waits. A mailbox that closed in
  /// the meantime takes nothing back: the tail is dropped outside the
  /// gate instead.
  fn restore_system_batch(&self, tail: VecDeque<SystemMessage>) {
    if tail.is_empty() {
      return;
    }
    let status = &self.status;
    let refused = self.gate.with(|system| {
      if status.is_closed() {
        Some(tail)
      } else {
        let mut restored = tail;
        let mut queued = mem::take(system);
        restored.append(&mut queued);
        *system = restored;
        status.raise_system_flag();
        None
      }
    });
    drop(refused);
  }

  /// Handles every waiting system message (Pekko's
  /// `processAllSystemMessages`). One drain takes the whole queue at
  /// once and handles its messages in order; messages sent while a drain
  /// runs wait in the queue and form the next drain, which runs before
  /// the next normal message. When a call in the drain closes the
  /// mailbox, the close clean-up runs inside that call, and the drain
  /// then hands its unhandled tail to the cell's closed route, one
  /// message at a time and in order, instead of invoking it. A call that
  /// unwinds out of the drain leaves its tail with the batch guard,
  /// which restores it ahead of newer arrivals while the mailbox is
  /// open and drops it once the mailbox has closed.
  pub(crate) fn process_all_system_messages(&self, cell: &mut C, env: &mut C::Env) {
    loop {
      // Return without locking the system queue.
      if self.status.is_closed() || !self.status.has_system_messages() {
        return;
      }
      let batch = self.take_system_batch();
      if batch.is_empty() {
        return;
      }
      let mut guard = SystemBatchGuard { mailbox: self, batch };
      while let Some(message) = guard.batch.pop_front() {
        cell.system_invoke(env, self, message);
        if self.status.is_closed() {
          let tail = guard.batch.take_tail();
          drop(guard);
          for message in tail {
            cell.route_closed_system_message(env, self, message);
          }
          return;
        }
      }
      drop(guard);
    }
  }

  /// Hands normal messages to the actor, up to the throughput (or `budget`
  /// when one is given) and the deadline, and handles the system messages
  /// that arrive after each one (Pekko's `processMailbox`). It looks at the
  /// flag, not at the system queue, after each message. A message after which
  /// the actor yields ends the run there. Returns how many messages it took.
  pub(crate) fn process_mailbox(&self, cell: &mut C, env: &mut C::Env, budget: Option<Throughput>) -> usize {
    let mut left = budget.unwrap_or(self.limits.throughput()).messages();
    let deadline = self.limits.deadline_from_now();
    let mut delivered = 0;
    while self.status.should_process_message() {
      let Some(envelope) = self.queue.dequeue() else { break };
      let next = {
        let _processing = ProcessingGuard::enter(&self.processing);
        cell.invoke(env, self, envelope)
      };
      delivered += 1;
      self.process_all_system_messages(cell, env);
      if next == Next::Yield {
        break;
      }
      let before_deadline = match deadline {
        | None => true,
        | Some((at, clock)) => clock.monotonic() < at,
      };
      if left > 1 && before_deadline {
        left -= 1;
      } else {
        break;
      }
    }
    delivered
  }
}

enum SystemBatch {
  Empty,
  Single(Option<SystemMessage>),
  Batch(VecDeque<SystemMessage>),
}

impl SystemBatch {
  fn is_empty(&self) -> bool {
    match self {
      | Self::Empty => true,
      | Self::Single(message) => message.is_none(),
      | Self::Batch(batch) => batch.is_empty(),
    }
  }

  fn pop_front(&mut self) -> Option<SystemMessage> {
    match self {
      | Self::Empty => None,
      | Self::Single(message) => message.take(),
      | Self::Batch(batch) => batch.pop_front(),
    }
  }

  fn take_tail(&mut self) -> VecDeque<SystemMessage> {
    match self {
      | Self::Empty => VecDeque::new(),
      | Self::Single(message) => {
        let mut tail = VecDeque::new();
        if let Some(message) = message.take() {
          tail.push_back(message);
        }
        tail
      },
      | Self::Batch(batch) => mem::take(batch),
    }
  }
}

// On unwind, restore the unhandled tail in FIFO order while open.
// If closed, drop the tail outside the gate.
struct SystemBatchGuard<'a, C: MailboxCell> {
  mailbox: &'a Mailbox<C>,
  batch: SystemBatch,
}

impl<C: MailboxCell> Drop for SystemBatchGuard<'_, C> {
  fn drop(&mut self) {
    let tail = self.batch.take_tail();
    if tail.is_empty() {
      return;
    }
    if self.mailbox.is_closed() {
      drop(tail);
    } else {
      self.mailbox.restore_system_batch(tail);
    }
  }
}

struct ProcessingGuard<'a>(&'a AtomicBool);

impl<'a> ProcessingGuard<'a> {
  fn enter(flag: &'a AtomicBool) -> Self {
    flag.store(true, Ordering::Release);
    Self(flag)
  }
}

impl Drop for ProcessingGuard<'_> {
  fn drop(&mut self) {
    self.0.store(false, Ordering::Release);
  }
}
