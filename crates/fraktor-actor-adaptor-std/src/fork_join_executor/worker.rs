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

use std::cell::Cell;
use std::sync::Arc;
use std::thread_local;

use fraktor_actor_port::ExecutionHost;

use super::pool::Pool;
use super::scheduling_policy::{poll_shared_first, LOCAL_RUN_LIMIT};
use super::Task;
use crate::host::StdExecutionHost;

thread_local! {
  static CURRENT: Cell<Option<(usize, usize)>> = const { Cell::new(None) };
}

/// Runs `task` and ends a panic inside it, as JDK `ForkJoinTask.doExec`
/// ends a throwable by recording it on the task. The panic hook has already
/// reported the panic, and the worker goes on with its next run. A panic in
/// the drop of the payload ends there as well.
fn run_to_end(task: Task) {
  let mut task = Some(task);
  let outcome = StdExecutionHost.catch(&mut || {
    if let Some(task) = task.take() {
      task();
    }
  });
  if let Err(payload) = outcome {
    let mut payload = Some(payload);
    drop(StdExecutionHost.catch(&mut || drop(payload.take())));
  }
}

pub(super) fn current_worker(pool: &Pool) -> Option<usize> {
  CURRENT.with(Cell::get).filter(|(identity, _)| *identity == pool_identity(pool)).map(|(_, index)| index)
}

fn pool_identity(pool: &Pool) -> usize {
  // A worker holds an Arc for the entire time its identity is registered.
  pool as *const Pool as usize
}

pub(super) struct Worker {
  pool: Arc<Pool>,
  index: usize,
  streak: u8,
  searching: bool,
}

impl Worker {
  pub(super) fn new(pool: Arc<Pool>, index: usize) -> Self {
    Self { pool, index, streak: 0, searching: false }
  }

  pub(super) fn run(mut self) {
    CURRENT.set(Some((pool_identity(&self.pool), self.index)));
    while let Some(task) = self.claim() {
      run_to_end(task);
    }
    CURRENT.set(None);
  }

  fn claim(&mut self) -> Option<Task> {
    loop {
      // Observe close before the final pass over every queue.
      let closing = self.pool.is_closed();
      if let Some(task) = self.own_or_shared() {
        self.finish_search();
        return Some(task);
      }
      if !self.searching {
        self.pool.begin_search();
        self.searching = true;
      }
      if let Some(task) = self.pool.steal(self.index) {
        self.finish_search();
        return Some(task);
      }
      if closing {
        self.finish_search();
        return None;
      }
      self.searching = self.pool.park(self.index);
    }
  }

  fn finish_search(&mut self) {
    if self.searching {
      self.searching = false;
      self.pool.end_search();
    }
  }

  fn own_or_shared(&mut self) -> Option<Task> {
    if poll_shared_first(self.streak, LOCAL_RUN_LIMIT) {
      self.streak = 0;
      return self.pool.take_shared().or_else(|| self.take_local());
    }
    if let Some(task) = self.take_local() {
      return Some(task);
    }
    self.streak = 0;
    self.pool.take_shared()
  }

  fn take_local(&mut self) -> Option<Task> {
    let task = self.pool.take_local(self.index)?;
    self.streak += 1;
    Some(task)
  }
}
