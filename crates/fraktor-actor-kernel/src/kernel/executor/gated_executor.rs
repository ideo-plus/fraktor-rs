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

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, VecDeque};

use fraktor_actor_port::{WakeSignal, WakeSignalFactory};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::kernel::dispatch::DispatcherPrerequisites;
use crate::kernel::executor::Executor;
use crate::kernel::setup::ActorSystemSetup;
use crate::kernel::sync::{lock, Arc};

#[cfg(test)]
#[path = "gated_executor_test.rs"]
mod tests;

/// The value of the holder record while no named execution context holds
/// the permit. A boundary that names a context with this value is treated
/// as one that cannot tell contexts apart.
const NO_HOLDER: usize = usize::MAX;

/// The longest a waiter sleeps on its signal before it looks again whether
/// the permit was handed over. The hand-over raises the signal, so this
/// only bounds the sleep for a signal that cannot take an endless wait.
const LONGEST_SLEEP: core::time::Duration = core::time::Duration::from_secs(1);

/// How many permits of systems with waiters each execution context holds
/// (W1 in docs/design/issue-234-multithread-executor.md, 11.14.4). A context
/// that holds one is refused instead of waiting for another, so that two
/// contexts never wait for each other. Only systems with waiters count: a
/// system without them never makes anyone wait.
static WAITING_HOLDS: spin::Mutex<BTreeMap<usize, usize>> = spin::Mutex::new(BTreeMap::new());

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

/// Proof that the caller is the outermost holder of the permit, after its
/// work has returned: no `receive` and no termination callback of this
/// system is on the stack. Only a [`HolderRecord`] makes one, so the system
/// can close only there.
pub(crate) struct SettlePoint<'a> {
  _record: &'a HolderRecord<'a>,
}

impl<'a> HolderRecord<'a> {
  /// Returns the proof that the work of this holder has returned.
  pub(crate) const fn settle_point(&'a self) -> SettlePoint<'a> {
    SettlePoint { _record: self }
  }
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
  pub(crate) fn take_permit(&self) -> Permit<'_> {
    let Some(waiting) = &self.waiting else {
      return Permit::Refusing { _guard: lock(&self.permit) };
    };
    let context = self.declared_context();
    if waiting.try_take() {
      take_hold(context);
      return Permit::Waiting { gate: self, context };
    }
    if context.is_none_or(holds_waiting_permit) {
      panic!("already borrowed: re-entrant or concurrent use");
    }
    waiting.wait_for_hand_over();
    take_hold(context);
    Permit::Waiting { gate: self, context }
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
    crate::kernel::execution_host::context_id()
      .or_else(|| self.executor.boundary_reentry_context_id())
      .filter(|context| *context != NO_HOLDER)
  }

  /// Returns whether `context` holds the permit further out on its call
  /// stack. No context, `None`, never does.
  pub(crate) fn is_held_by(&self, context: Option<usize>) -> bool {
    context.is_some_and(|context| context != NO_HOLDER && self.holder.load(Ordering::Acquire) == context)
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
    *WAITING_HOLDS.lock().entry(context).or_insert(0) += 1;
  }
}

fn release_hold(context: Option<usize>) {
  if let Some(context) = context {
    let mut holds = WAITING_HOLDS.lock();
    if let Some(count) = holds.get_mut(&context) {
      *count -= 1;
      if *count == 0 {
        holds.remove(&context);
      }
    }
  }
}

fn holds_waiting_permit(context: usize) -> bool {
  WAITING_HOLDS.lock().contains_key(&context)
}

/// Whether `context` holds the permit of a system with waiters besides the
/// one it is about to give back. Taking that one back later would wait while
/// holding another (W1), so the caller keeps it instead.
fn holds_other_waiting_permit(context: Option<usize>) -> bool {
  context.is_none_or(|context| WAITING_HOLDS.lock().get(&context).copied().unwrap_or(0) > 1)
}
