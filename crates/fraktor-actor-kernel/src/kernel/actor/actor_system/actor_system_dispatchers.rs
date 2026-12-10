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

//! The entries of an actor system that look up its dispatchers.

use crate::kernel::actor::actor_system::actor_system_value::ActorSystem;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::ConfigurationException;
use crate::kernel::dispatch::{MessageDispatcher, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
use crate::kernel::executor::Executor;
use crate::kernel::sync::Arc;
use fraktor_actor_kernel_domain::executor::PoolDrainDecision;

impl ActorSystem {
  /// Returns the default dispatcher of the system.
  ///
  /// Mirrors `ActorSystem.dispatcher` and `Dispatchers.defaultGlobalDispatcher`
  /// (`ActorSystem.scala:1005`, `Dispatchers.scala:139`).
  ///
  /// # Panics
  ///
  /// Panics when the default dispatcher's id is an alias that leads nowhere,
  /// as Pekko's `defaultGlobalDispatcher` throws `ConfigurationException`
  /// (`Dispatchers.scala:129`, `Dispatchers.scala:149`).
  pub fn dispatcher(&self) -> MessageDispatcher {
    self.lookup_dispatcher(DEFAULT_DISPATCHER_ID).unwrap_or_else(|error| panic!("{error}"))
  }

  /// Returns the internal dispatcher of the system.
  ///
  /// Mirrors `Dispatchers.internalDispatcher` (`Dispatchers.scala:136`).
  ///
  /// # Panics
  ///
  /// Panics when `pekko.actor.internal-dispatcher` is an alias that leads
  /// nowhere, as Pekko's `internalDispatcher` throws `ConfigurationException`.
  pub fn internal_dispatcher(&self) -> MessageDispatcher {
    self.lookup_dispatcher(INTERNAL_DISPATCHER_ID).unwrap_or_else(|error| panic!("{error}"))
  }

  /// Returns the dispatcher `id` names, following aliases.
  ///
  /// Mirrors `Dispatchers.lookup` (`Dispatchers.scala:149`).
  ///
  /// # Errors
  ///
  /// Returns a [`ConfigurationException`] when no dispatcher of the system
  /// has the id, or an alias leads nowhere.
  pub fn lookup_dispatcher(&self, id: &str) -> Result<MessageDispatcher, ConfigurationException> {
    Executor::lend(&self.executor, |executor| executor.lookup_dispatcher(id)).map_err(ConfigurationException::new)
  }

  /// Returns the system's internal task executor for non-reentrant
  /// continuations such as `CoordinatedShutdown`.
  pub(crate) fn internal_task_executor(&self) -> Arc<dyn TaskExecutor> {
    self.executor.executor().internal_task_executor()
  }

  /// Runs the executor with `run` until idle, draining queued internal tasks
  /// and publishing each unsubscriber debug event outside the system's permit.
  pub(super) fn drain_executor(&self, run: fn(&Executor)) {
    self.drain_executor_with_wait(run, false);
  }

  /// Drives termination on the calling context until the executor, queued
  /// internal tasks, and all in-flight pool worker tasks / deferred
  /// completions have settled (#2242).
  pub(super) fn drain_end_until_idle(&self) {
    self.drain_executor_with_wait(|executor| executor.run_end_until_idle(), true);
  }

  fn drain_executor_with_wait(&self, run: fn(&Executor), wait_for_workers: bool) {
    let drain = |executor: &Executor| {
      run(executor);
      executor.take_unsubscriber_debug()
    };
    let holds_outer_permit = self.executor.holds_any_permit(self.executor.declared_context());
    loop {
      self.executor.executor().drain_internal_tasks();
      let observed_epoch = self.executor.executor().pool_drain_epoch();
      let mut pending = Executor::lend(&self.executor, drain);
      while let Some(publication) = pending {
        if !publication.publish(Some(&self.executor)) {
          self.executor.executor().drain_internal_tasks();
          return;
        }
        pending = Executor::try_lend(&self.executor, drain).flatten();
      }
      if wait_for_workers && !holds_outer_permit {
        match self.executor.executor().pool_drain_decision(observed_epoch) {
          | PoolDrainDecision::DrainQueued | PoolDrainDecision::Redrive => continue,
          | PoolDrainDecision::WaitForWorkers => {
            self.executor.executor().wait_for_pool_workers(observed_epoch);
            continue;
          },
          | PoolDrainDecision::Idle => return,
        }
      }
      if !self.executor.executor().has_internal_tasks() {
        return;
      }
    }
  }
}
