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

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use fraktor_actor_port::{DispatcherExecutor, RejectedExecution};

mod idle_workers;
mod pool;
mod scheduling_policy;
mod worker;

use pool::Pool;

type Task = Box<dyn FnOnce() + Send>;

/// A FIFO fork-join executor for runs submitted by a dispatcher.
///
/// A run that submits work to its own pool puts it on its worker's queue.
/// Both the worker and its peers take from the front. Other submissions
/// enter a shared FIFO, which each worker checks after at most three local
/// runs. A panic inside a run ends that run only: the worker goes on with
/// its next run on the same thread, as a JDK `ForkJoinPool` worker survives
/// a task that completes exceptionally.
///
/// The pool starts all its workers at once, names them `<name>-1` to
/// `<name>-<threads>`, and keeps them until shutdown. An idle worker parks
/// and is never ended for being idle, so the pool does not shrink.
pub(crate) struct ForkJoinExecutor {
  pool: Arc<Pool>,
}

impl ForkJoinExecutor {
  pub(crate) fn new(name: &str, threads: NonZeroUsize) -> Self {
    assert!(!name.contains('\0'), "the name of a fork-join pool cannot contain a NUL byte: {name:?}");
    let executor = Self { pool: Arc::new(Pool::new(name, threads)) };
    for worker in 0..threads.get() {
      // If a spawn fails, dropping the executor also closes the workers that started.
      if let Err(error) = Pool::start_worker(&executor.pool, worker) {
        panic!("failed to start a thread of {name}: {error}");
      }
    }
    executor
  }
}

impl DispatcherExecutor for ForkJoinExecutor {
  fn execute(&self, task: Task) -> Result<(), RejectedExecution> {
    self.pool.submit(task)
  }

  fn shutdown(&self) {
    self.pool.close();
  }
}

impl Drop for ForkJoinExecutor {
  fn drop(&mut self) {
    self.shutdown();
  }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
