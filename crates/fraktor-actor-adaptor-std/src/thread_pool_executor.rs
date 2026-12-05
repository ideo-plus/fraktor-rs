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

//! A fixed pool of named threads that runs the tasks a dispatcher hands it.

use std::collections::VecDeque;
use std::io;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;

use fraktor_actor_port::{DispatcherExecutor, RejectedExecution};

#[cfg(test)]
#[path = "thread_pool_executor_test.rs"]
mod tests;

type Task = Box<dyn FnOnce() + Send>;

/// A [`DispatcherExecutor`] with a fixed number of threads that take tasks
/// from one queue, first in, first out.
///
/// Mirrors the `ThreadPoolExecutor` that Pekko's `thread-pool-executor`
/// builds with `fixed-pool-size` (`ThreadPoolBuilder.scala`), and the one
/// thread of a `PinnedDispatcher` (`PinnedDispatcher.scala`). The threads
/// are named `<name>-<n>`, counting from 1, as Pekko's
/// `MonitorableThreadFactory` names them (`ThreadPoolBuilder.scala:251`); a
/// dispatcher passes `<system name>-<dispatcher id>` as `name`.
///
/// A task that panics ends its thread, and the pool starts a new one in its
/// place, with the next number, while there is work for it, as `java.util.concurrent.ThreadPoolExecutor`
/// replaces a worker that a task's exception ends. After
/// [`shutdown`](DispatcherExecutor::shutdown), the pool refuses new tasks;
/// its threads finish the tasks already queued and then end. Dropping the
/// pool shuts it down.
pub struct ThreadPoolExecutor {
  shared: Arc<Shared>,
}

struct Shared {
  name: String,
  state: Mutex<State>,
  available: Condvar,
  started: AtomicU64,
}

struct State {
  tasks: VecDeque<Task>,
  shutdown: bool,
}

/// Starts a thread in place of the one it lives on when a task panics,
/// unless the pool is shut down with no task left (`processWorkerExit`). A
/// thread the operating system refuses is not started: panicking again
/// while unwinding would abort the process.
struct Replacement(Arc<Shared>);

impl ThreadPoolExecutor {
  /// Starts `threads` threads named `<name>-1` to `<name>-<threads>`.
  ///
  /// # Panics
  ///
  /// Panics when the operating system refuses to start a thread.
  pub fn new(name: &str, threads: NonZeroUsize) -> Self {
    let shared = Arc::new(Shared {
      name: name.to_owned(),
      state: Mutex::new(State { tasks: VecDeque::new(), shutdown: false }),
      available: Condvar::new(),
      started: AtomicU64::new(0),
    });
    for _ in 0..threads.get() {
      if let Err(error) = Shared::start_thread(&shared) {
        panic!("failed to start a thread of {name}: {error}");
      }
    }
    Self { shared }
  }
}

impl DispatcherExecutor for ThreadPoolExecutor {
  fn execute(&self, task: Task) -> Result<(), RejectedExecution> {
    let mut state = self.shared.lock();
    if state.shutdown {
      return Err(RejectedExecution::new(task));
    }
    state.tasks.push_back(task);
    drop(state);
    self.shared.available.notify_one();
    Ok(())
  }

  fn shutdown(&self) {
    self.shared.lock().shutdown = true;
    self.shared.available.notify_all();
  }
}

impl Drop for ThreadPoolExecutor {
  fn drop(&mut self) {
    self.shutdown();
  }
}

impl Shared {
  fn lock(&self) -> MutexGuard<'_, State> {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn start_thread(shared: &Arc<Self>) -> io::Result<()> {
    let number = shared.started.fetch_add(1, Ordering::Relaxed) + 1;
    let worker = Arc::clone(shared);
    thread::Builder::new().name(format!("{}-{number}", shared.name)).spawn(move || worker.work()).map(drop)
  }

  fn work(self: Arc<Self>) {
    let _replacement = Replacement(Arc::clone(&self));
    while let Some(task) = self.take() {
      task();
    }
  }

  /// Waits for the next task. Returns `None` once the pool is shut down and
  /// no task is left.
  fn take(&self) -> Option<Task> {
    let mut state = self.lock();
    loop {
      if let Some(task) = state.tasks.pop_front() {
        return Some(task);
      }
      if state.shutdown {
        return None;
      }
      state = self.available.wait(state).unwrap_or_else(|poisoned| poisoned.into_inner());
    }
  }
}

impl Drop for Replacement {
  fn drop(&mut self) {
    let needed = {
      let state = self.0.lock();
      !state.shutdown || !state.tasks.is_empty()
    };
    if thread::panicking() && needed {
      let _refused = Shared::start_thread(&self.0);
    }
  }
}
