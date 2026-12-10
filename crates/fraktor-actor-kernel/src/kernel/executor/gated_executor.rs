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

//! The executor of one system behind the permit to drive it.

use alloc::{
  boxed::Box,
  collections::{BTreeMap, VecDeque},
  vec::Vec,
};

use fraktor_actor_kernel_domain::executor::PermitAcquireDecision;
use fraktor_actor_port::{WakeSignal, WakeSignalFactory};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::kernel::{
  actor::setup::ActorSystemSetup,
  dispatch::DispatcherPrerequisites,
  executor::Executor,
  sync::{lock, Arc, StaticLockCell},
};

#[cfg(test)]
#[path = "gated_executor_test.rs"]
mod tests;

use crate::kernel::execution_host;
/// The value of the holder record while no named execution context holds
/// the permit. A boundary that names a context with this value is treated
/// as one that cannot tell contexts apart.
use core::hint;
use core::time::Duration;
const NO_HOLDER: usize = usize::MAX;

/// The longest a waiter sleeps on its signal before it looks again whether
/// the permit was handed over. The hand-over raises the signal, so this
/// only bounds the sleep for a signal that cannot take an endless wait.
const LONGEST_SLEEP: Duration = Duration::from_secs(1);

/// How many permits of systems with waiters each execution context holds
/// (W1 in docs/design/issue-234-multithread-executor.md, 11.14.4). A context
/// that holds one is refused instead of waiting for another, so that two
/// contexts never wait for each other. Only systems with waiters count: a
/// system without them never makes anyone wait.
static WAITING_HOLDS: StaticLockCell<BTreeMap<usize, usize>> =
  StaticLockCell::new_static("GatedExecutor::waiting_holds", BTreeMap::new());

/// The executor of one system and its execution permit.
///
/// Every operation of the executor takes `&self`: its tables keep their
/// own short locks. The permit is what remains of the lock that used to
/// wrap the whole executor, and it has one job: one execution context
/// drives a system at a time. A context that already holds the permit
/// further out on its call stack, as an actor's `receive` does when it
/// calls back into its system, reuses it (`Executor::lend`). Another
/// context is refused at once, as design decision D5 fixes, unless the
/// system's setup holds `DispatcherPrerequisites` (#256): then it waits, and
/// the holder hands the permit to the context that waited longest when it
/// gives it back. A context that holds the permit of a system with waiters
/// is still refused (W1). The model is
/// `crates/fraktor-actor/specs/execution_permit.qnt`.
///
/// The gate keeps the context that holds the permit in `holder`. It names
/// the context through the execution host the binary links: a `std` build
/// names each thread, whatever the boundary names (#688). A host that cannot
/// tell contexts apart, as in a `no_std` build, leaves it to the context the
/// boundary names (`ShardBoundary::reentry_context_id`, #689).
pub(crate) struct GatedExecutor {
  executor: Executor,
  permit: spin::Mutex<()>,
  holder: AtomicUsize,
  /// How many calls on the holder's stack reuse the permit. A call that
  /// reuses it runs inside one that took it, which must not give it back.
  reuses: AtomicUsize,
  waiting: Option<WaitingPermit>,
  /// How many runs of calling-thread mailboxes hold the permit of this
  /// system, taken on their sender's thread (#259). While one does, a
  /// caller from another context waits for the permit instead of being
  /// refused, as Pekko's `CallingThreadDispatcher` makes a thread wait for
  /// the actor's lock (`CallingThreadDispatcher.scala:310-336`).
  calling_thread_runs: AtomicUsize,
  /// How many calling-thread runs have ever been marked. A caller that finds
  /// the permit taken and no run marked tells a run that came and went in
  /// between, whose count changed, from a holder that is no such run.
  calling_thread_entries: AtomicUsize,
  /// How many callers wait for a calling-thread run to give the permit back.
  calling_thread_waiters: AtomicUsize,
  /// Execution contexts currently running a calling-thread actor under a
  /// per-actor `ctdLock` without holding the system permit (`holder` stays
  /// owned by the permit holder). Unbounded so any number of concurrent
  /// calling-thread runs can reenter `Executor::lend` without deadlocking
  /// against the permit holder (#2224).
  calling_thread_contexts: StaticLockCell<Vec<usize>>,
}

/// Keeps a permit-less calling-thread execution context registered for
/// reentrant `Executor::lend` checks until the calling-thread run ends (#2224).
pub(crate) struct CallingThreadContextGuard<'a> {
  gate: &'a GatedExecutor,
  context: Option<usize>,
}

impl Drop for CallingThreadContextGuard<'_> {
  fn drop(&mut self) {
    if let Some(context) = self.context {
      self.gate.calling_thread_contexts.with(|contexts| {
        if let Some(pos) = contexts.iter().rposition(|&c| c == context) {
          contexts.remove(pos);
        }
      });
    }
  }
}

/// Marks a run of a calling-thread mailbox that takes the permit of its
/// system on the sender's thread, while it lives. The sender's context then
/// holds a permit others may wait for (W1), as one of a system with waiters
/// does.
pub(crate) struct CallingThreadRun<'a> {
  gate: &'a GatedExecutor,
  /// The context whose hold the mark took. A system with waiters records
  /// none here: the permit the run takes records its own hold, and one run
  /// counts once (`ctOwner` in `execution_permit.qnt`).
  held: Option<usize>,
}

impl Drop for CallingThreadRun<'_> {
  fn drop(&mut self) {
    release_hold(self.held);
    self.gate.calling_thread_runs.fetch_sub(1, Ordering::SeqCst);
  }
}

/// Counts a caller that waits for a calling-thread run to give the permit
/// back, while it lives.
struct CallingThreadWaiter<'a> {
  gate: &'a GatedExecutor,
}

impl<'a> CallingThreadWaiter<'a> {
  fn join(gate: &'a GatedExecutor) -> Self {
    gate.calling_thread_waiters.fetch_add(1, Ordering::AcqRel);
    Self { gate }
  }
}

impl Drop for CallingThreadWaiter<'_> {
  fn drop(&mut self) {
    self.gate.calling_thread_waiters.fetch_sub(1, Ordering::AcqRel);
  }
}

/// Takes the permit back after a sleep without it, also when the sleep
/// unwinds, so that the call that took it gives back what it holds.
struct Retake<'a> {
  gate: &'a GatedExecutor,
  waiting: &'a WaitingPermit,
  context: Option<usize>,
}

impl Drop for Retake<'_> {
  fn drop(&mut self) {
    self.waiting.wait_for_hand_over();
    take_hold(self.context);
    if let Some(context) = self.context {
      self.gate.holder.store(context, Ordering::Release);
    }
  }
}

/// Counts one call that reuses the permit, while it lives.
pub(crate) struct ReuseRecord<'a> {
  gate: &'a GatedExecutor,
}

impl Drop for ReuseRecord<'_> {
  fn drop(&mut self) {
    self.gate.reuses.fetch_sub(1, Ordering::AcqRel);
  }
}

/// The permit of a system whose callers wait for it: whether it is held,
/// and who waits for it, first come first.
struct WaitingPermit {
  signals: Arc<dyn WakeSignalFactory>,
  state: spin::Mutex<WaitingState>,
}

struct WaitingState {
  held: bool,
  waiters: VecDeque<Arc<Waiter>>,
}

/// One caller waiting for the permit, and the signal it sleeps on.
struct Waiter {
  handed: AtomicBool,
  signal: Box<dyn WakeSignal>,
}

/// The permit of a system, held for as long as this value lives.
pub(crate) enum Permit<'a> {
  /// The permit of a system that refuses another caller at once.
  Refusing { _guard: spin::MutexGuard<'a, ()> },
  /// The permit of a system whose callers wait; dropping it hands it to the
  /// first waiter.
  Waiting { gate: &'a GatedExecutor, context: Option<usize> },
}

/// Keeps the holder of a permit recorded on its gate, and clears it when
/// the call that took the permit returns or unwinds.
pub(crate) struct HolderRecord<'a> {
  gate: &'a GatedExecutor,
  recorded: bool,
}

impl Drop for HolderRecord<'_> {
  fn drop(&mut self) {
    if self.recorded {
      self.gate.holder.store(NO_HOLDER, Ordering::Release);
    }
  }
}

impl Drop for Permit<'_> {
  fn drop(&mut self) {
    if let Self::Waiting { gate, context } = self {
      if let Some(waiting) = &gate.waiting {
        release_hold(*context);
        waiting.give_back();
      }
    }
  }
}

impl GatedExecutor {
  pub(crate) const fn new(executor: Executor) -> Self {
    Self {
      executor,
      permit: spin::Mutex::new(()),
      holder: AtomicUsize::new(NO_HOLDER),
      reuses: AtomicUsize::new(0),
      waiting: None,
      calling_thread_runs: AtomicUsize::new(0),
      calling_thread_entries: AtomicUsize::new(0),
      calling_thread_waiters: AtomicUsize::new(0),
      calling_thread_contexts: StaticLockCell::new_static("GatedExecutor::calling_thread_contexts", Vec::new()),
    }
  }

  /// A gate whose callers wait for the permit when `setup` holds
  /// `DispatcherPrerequisites`, and one that refuses them at once otherwise.
  pub(crate) fn for_setup(setup: &ActorSystemSetup, executor: Executor) -> Self {
    match setup.get::<DispatcherPrerequisites>() {
      | Some(prerequisites) => Self::with_waiting(executor, Arc::clone(prerequisites.signals())),
      | None => Self::new(executor),
    }
  }

  /// A gate whose callers wait for the permit, sleeping on the signals
  /// `signals` makes.
  pub(crate) fn with_waiting(executor: Executor, signals: Arc<dyn WakeSignalFactory>) -> Self {
    executor.set_internal_wait_signals(Arc::clone(&signals));
    let waiting =
      WaitingPermit { signals, state: spin::Mutex::new(WaitingState { held: false, waiters: VecDeque::new() }) };
    Self { waiting: Some(waiting), ..Self::new(executor) }
  }

  /// Returns the executor, shared with every caller that holds or reuses
  /// the permit.
  pub(crate) const fn executor(&self) -> &Executor {
    &self.executor
  }

  /// Takes the permit. A system without waiters panics with "already
  /// borrowed" when another caller holds it; a system with waiters makes the
  /// caller wait for it, unless the caller holds the permit of such a
  /// system already (W1).
  ///
  /// A system without waiters makes the caller wait instead while a
  /// calling-thread run holds the permit, unless the caller holds a permit
  /// others may wait for (W1) or no context can be named for it.
  pub(crate) fn take_permit(&self) -> Permit<'_> {
    self.acquire_permit(false).expect("take_permit without deferral never defers")
  }

  /// Takes the permit, or returns `None` when `may_defer` is `true`, the
  /// system has waiters, the permit is currently held, and W1 forbids the
  /// caller from waiting (#1630).
  pub(crate) fn acquire_permit(&self, may_defer: bool) -> Option<Permit<'_>> {
    let Some(waiting) = &self.waiting else {
      return Some(self.take_refusing_permit());
    };
    let context = self.declared_context();
    let permit_free = waiting.try_take();
    let caller_can_wait = !context.is_none_or(holds_waiting_permit);
    match PermitAcquireDecision::decide(false, permit_free, true, caller_can_wait, may_defer) {
      | PermitAcquireDecision::Take => {
        take_hold(context);
        Some(Permit::Waiting { gate: self, context })
      },
      | PermitAcquireDecision::Wait => {
        waiting.wait_for_hand_over();
        take_hold(context);
        Some(Permit::Waiting { gate: self, context })
      },
      | PermitAcquireDecision::Defer => None,
      | PermitAcquireDecision::Refuse | PermitAcquireDecision::Reuse => {
        panic!("already borrowed: re-entrant or concurrent use");
      },
    }
  }

  /// Takes the permit of a system without waiters, waiting while a
  /// calling-thread run on another context holds it.
  ///
  /// The mark of a run spans the permit it takes, from before the take to
  /// after the give-back. A caller that read no mark and an unchanged count
  /// of marks around a failed take therefore met a holder that is no
  /// calling-thread run, and panics; otherwise it tries again.
  fn take_refusing_permit(&self) -> Permit<'_> {
    let may_wait = self.declared_context().is_some_and(|context| !holds_waiting_permit(context));
    if !may_wait {
      return Permit::Refusing { _guard: lock(&self.permit) };
    }
    let mut waiting = None;
    loop {
      let entries = self.calling_thread_entries.load(Ordering::SeqCst);
      let runs = self.calling_thread_runs.load(Ordering::SeqCst);
      if runs == 0 {
        if let Some(guard) = self.permit.try_lock() {
          // Counted until the permit is taken, so that no one finds it free
          // ahead of this waiter.
          drop(waiting);
          return Permit::Refusing { _guard: guard };
        }
        if self.calling_thread_entries.load(Ordering::SeqCst) == entries {
          drop(waiting);
          panic!("already borrowed: re-entrant or concurrent use");
        }
      }
      if waiting.is_none() {
        waiting = Some(CallingThreadWaiter::join(self));
      }
      hint::spin_loop();
    }
  }

  /// Marks a calling-thread run that is about to take the permit on the
  /// caller's context, for as long as the returned record lives (#259).
  pub(crate) fn enter_calling_thread_run(&self) -> CallingThreadRun<'_> {
    let held = self.declared_context().filter(|_| self.waiting.is_none());
    take_hold(held);
    self.calling_thread_runs.fetch_add(1, Ordering::SeqCst);
    self.calling_thread_entries.fetch_add(1, Ordering::SeqCst);
    CallingThreadRun { gate: self, held }
  }

  /// Takes the permit when no other caller holds it or waits for it.
  pub(crate) fn try_take_permit(&self) -> Option<Permit<'_>> {
    let Some(waiting) = &self.waiting else {
      return self.permit.try_lock().map(|guard| Permit::Refusing { _guard: guard });
    };
    if !waiting.try_take() {
      return None;
    }
    let context = self.declared_context();
    take_hold(context);
    Some(Permit::Waiting { gate: self, context })
  }

  /// Counts a call that reuses the permit its context holds further out,
  /// for as long as the returned record lives.
  pub(crate) fn enter_reuse(&self) -> ReuseRecord<'_> {
    self.reuses.fetch_add(1, Ordering::AcqRel);
    ReuseRecord { gate: self }
  }

  /// Runs `sleep` without the permit when other callers wait for it, the
  /// caller holds it in the call that took it, and the caller holds no other
  /// permit of a system with waiters; takes it back, behind the callers that
  /// came first, before returning. Otherwise runs `sleep` as
  /// it is: a system without waiters makes no one wait, and a call that
  /// reuses the permit runs inside one that relies on keeping it.
  pub(crate) fn sleep_released<R>(&self, sleep: impl FnOnce() -> R) -> R {
    let context = self.declared_context();
    let Some(waiting) = &self.waiting else {
      return sleep();
    };
    if self.reuses.load(Ordering::Acquire) > 0 || !self.is_held_by(context) || holds_other_waiting_permit(context) {
      return sleep();
    }
    // Made before the permit is given back, so that a signal whose `notify`
    // panics while handing it over still takes it back on the unwind, and
    // the call that took it gives it back only once.
    let _retake = Retake { gate: self, waiting, context };
    self.holder.store(NO_HOLDER, Ordering::Release);
    release_hold(context);
    waiting.give_back();
    portable_atomic::fence(Ordering::SeqCst);
    self.executor.hand_parked_tickets_over();
    sleep()
  }

  /// Returns whether another caller waits for the permit instead of being
  /// refused at once.
  pub(crate) fn waits(&self) -> bool {
    self.waiting.is_some()
  }

  /// Returns the execution context of the caller: the one the execution
  /// host names (on `std`, the thread), or else the one the boundary names,
  /// or `None` when neither can tell.
  pub(crate) fn declared_context(&self) -> Option<usize> {
    execution_host::context_id()
      .or_else(|| self.executor.boundary_reentry_context_id())
      .filter(|context| *context != NO_HOLDER)
  }

  /// Returns whether `context` holds the permit further out on its call
  /// stack, or is currently inside a permit-less calling-thread run. No
  /// context, `None`, never does.
  pub(crate) fn is_held_by(&self, context: Option<usize>) -> bool {
    context.is_some_and(|context| {
      context != NO_HOLDER
        && (self.holder.load(Ordering::Acquire) == context
          || (self.calling_thread_runs.load(Ordering::Acquire) > 0
            && self.calling_thread_contexts.with(|contexts| contexts.contains(&context))))
    })
  }

  /// Returns whether `context` holds either this system's permit or any
  /// system's waiting permit (W1), so waiting for another worker thread could
  /// form a cycle.
  pub(crate) fn holds_any_permit(&self, context: Option<usize>) -> bool {
    self.is_held_by(context) || context.is_some_and(|context| context != NO_HOLDER && holds_waiting_permit(context))
  }

  /// Registers `context` as an active permit-less calling-thread runner
  /// without overwriting `holder`, so reentrant `Executor::lend` calls from
  /// that handler reuse executor access without deadlocking on the permit
  /// holder (#2224).
  pub(crate) fn record_calling_thread_context(&self, context: Option<usize>) -> CallingThreadContextGuard<'_> {
    let context = context.filter(|context| *context != NO_HOLDER);
    if let Some(context) = context {
      self.calling_thread_contexts.with(|contexts| contexts.push(context));
    }
    CallingThreadContextGuard { gate: self, context }
  }

  /// Records `context` as the holder of the permit just taken, for as long
  /// as the returned record lives. `None` records nothing.
  pub(crate) fn record_holder(&self, context: Option<usize>) -> HolderRecord<'_> {
    let context = context.filter(|context| *context != NO_HOLDER);
    if let Some(context) = context {
      self.holder.store(context, Ordering::Release);
    }
    HolderRecord { gate: self, recorded: context.is_some() }
  }
}

impl WaitingPermit {
  /// Takes the permit when it is free. A permit someone waits for is never
  /// free: its holder hands it over.
  fn try_take(&self) -> bool {
    let mut state = self.state.lock();
    if state.held {
      false
    } else {
      state.held = true;
      true
    }
  }

  /// Joins the end of the line and sleeps until the permit is handed over.
  /// A permit freed between the failed take and the join is taken at once.
  fn wait_for_hand_over(&self) {
    let waiter = Arc::new(Waiter { handed: AtomicBool::new(false), signal: self.signals.new_signal() });
    {
      let mut state = self.state.lock();
      if !state.held {
        state.held = true;
        return;
      }
      state.waiters.push_back(Arc::clone(&waiter));
    }
    while !waiter.handed.load(Ordering::Acquire) {
      waiter.signal.wait(LONGEST_SLEEP);
    }
  }

  /// Hands the permit to the first waiter, or frees it when no one waits.
  /// The waiter is woken outside the lock.
  fn give_back(&self) {
    let next = {
      let mut state = self.state.lock();
      let next = state.waiters.pop_front();
      if next.is_none() {
        state.held = false;
      }
      next
    };
    if let Some(waiter) = next {
      waiter.handed.store(true, Ordering::Release);
      waiter.signal.notify();
    }
  }
}

fn take_hold(context: Option<usize>) {
  if let Some(context) = context {
    WAITING_HOLDS.with(|holds| {
      *holds.entry(context).or_insert(0) += 1;
    });
  }
}

fn release_hold(context: Option<usize>) {
  if let Some(context) = context {
    WAITING_HOLDS.with(|holds| {
      if let Some(count) = holds.get_mut(&context) {
        *count -= 1;
        if *count == 0 {
          holds.remove(&context);
        }
      }
    });
  }
}

fn holds_waiting_permit(context: usize) -> bool {
  WAITING_HOLDS.with(|holds| holds.contains_key(&context))
}

/// Whether `context` holds the permit of a system with waiters besides the
/// one it is about to give back. Taking that one back later would wait while
/// holding another (W1), so the caller keeps it instead.
fn holds_other_waiting_permit(context: Option<usize>) -> bool {
  context.is_none_or(|context| WAITING_HOLDS.with(|holds| holds.get(&context).copied().unwrap_or(0) > 1))
}
