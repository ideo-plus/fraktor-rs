// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The tasks of the coordinated shutdown, by phase.

use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::vec::Vec;

use crate::kernel::actor_system::coordinated_shutdown::shutdown_task::{ShutdownTask, TaskFactory};
use crate::kernel::sync::Arc;

/// The tasks registered in each phase.
///
/// Mirrors `CoordinatedShutdown.tasks.registeredPhases`
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:405`
/// and `:510-534`). A phase keeps its entry once a task was registered in it,
/// even when every task has been cancelled, as the original's merge leaves an
/// empty set behind.
pub(crate) struct TaskRegistry {
  phases: spin::Mutex<BTreeMap<String, Vec<Arc<ShutdownTask>>>>,
}

impl TaskRegistry {
  pub(crate) fn new() -> Self {
    Self { phases: spin::Mutex::new(BTreeMap::new()) }
  }

  /// Adds a new task to `phase`, beside the tasks already there.
  pub(crate) fn register(self: &Arc<Self>, phase: &str, name: &str, factory: TaskFactory) -> Arc<ShutdownTask> {
    let task = Arc::new(ShutdownTask::new(String::from(phase), String::from(name), factory, Arc::downgrade(self)));
    self.phases.lock().entry(String::from(phase)).or_default().push(Arc::clone(&task));
    task
  }

  /// Removes `task`, which was cancelled, from its phase.
  pub(crate) fn remove(&self, task: &ShutdownTask) {
    let removed = {
      let mut phases = self.phases.lock();
      let tasks = phases.get_mut(task.phase());
      tasks.and_then(|tasks| {
        let index = tasks.iter().position(|registered| core::ptr::eq(Arc::as_ptr(registered), task))?;
        Some(tasks.remove(index))
      })
    };
    drop(removed);
  }

  /// Returns the tasks of `phase` as they are now, or `None` when no task
  /// was ever registered in it.
  pub(crate) fn tasks(&self, phase: &str) -> Option<Vec<Arc<ShutdownTask>>> {
    self.phases.lock().get(phase).cloned()
  }

  /// Returns the names of the phases a task was registered in.
  pub(crate) fn phases(&self) -> Vec<String> {
    self.phases.lock().keys().cloned().collect()
  }
}
