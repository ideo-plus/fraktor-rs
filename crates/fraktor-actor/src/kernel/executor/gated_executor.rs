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

use crate::kernel::executor::Executor;
use crate::kernel::sync::lock;

/// The executor of one system and its execution permit.
///
/// Every operation of the executor takes `&self`: its tables keep their
/// own short locks. The permit is what remains of the lock that used to
/// wrap the whole executor, and it has one job: one thread drives a system
/// at a time. A thread that already holds the permit further out on its
/// call stack, as an actor's `receive` does when it calls back into its
/// system, reuses it (`Executor::lend`); another thread is refused at once
/// until stage 5 of #234 (#256), as design decision D5 fixes. The model is
/// `crates/fraktor-actor/specs/execution_permit.qnt`.
pub(crate) struct GatedExecutor {
  executor: Executor,
  permit: spin::Mutex<()>,
}

impl GatedExecutor {
  pub(crate) const fn new(executor: Executor) -> Self {
    Self { executor, permit: spin::Mutex::new(()) }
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
}
