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

use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::executor::Executor;
use crate::kernel::sync::lock;

/// The value of the holder record while no named execution context holds
/// the permit. A boundary that names a context with this value is treated
/// as one that cannot tell contexts apart.
const NO_HOLDER: usize = usize::MAX;

/// The executor of one system and its execution permit.
///
/// Every operation of the executor takes `&self`: its tables keep their
/// own short locks. The permit is what remains of the lock that used to
/// wrap the whole executor, and it has one job: one execution context
/// drives a system at a time. A context that already holds the permit
/// further out on its call stack, as an actor's `receive` does when it
/// calls back into its system, reuses it (`Executor::lend`); another
/// context is refused at once until stage 5 of #234 (#256), as design
/// decision D5 fixes. The model is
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

impl GatedExecutor {
  pub(crate) const fn new(executor: Executor) -> Self {
    Self { executor, permit: spin::Mutex::new(()), holder: AtomicUsize::new(NO_HOLDER) }
  }

  /// Returns the executor, shared with every caller that holds or reuses
  /// the permit.
  pub(crate) const fn executor(&self) -> &Executor {
    &self.executor
  }

  /// Takes the permit, panicking with "already borrowed" when another
  /// caller holds it.
  pub(crate) fn take_permit(&self) -> spin::MutexGuard<'_, ()> {
    lock(&self.permit)
  }

  /// Takes the permit when no other caller holds it.
  pub(crate) fn try_take_permit(&self) -> Option<spin::MutexGuard<'_, ()>> {
    self.permit.try_lock()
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
