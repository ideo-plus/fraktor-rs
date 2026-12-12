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

use std::collections::VecDeque;
use std::io;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use fraktor_actor_port::RejectedExecution;

use super::idle_workers::IdleWorkers;
use super::worker::{current_worker, Worker};
use super::{lock, Task};

pub(super) struct Pool {
  name: String,
  local: Vec<Mutex<VecDeque<Task>>>,
  shared: Mutex<VecDeque<Task>>,
  closed: AtomicBool,
  idle: IdleWorkers,
}

impl Pool {
  pub(super) fn new(name: &str, threads: NonZeroUsize) -> Self {
    Self {
      name: name.to_owned(),
      local: (0..threads.get()).map(|_| Mutex::default()).collect(),
      shared: Mutex::default(),
      closed: AtomicBool::new(false),
      idle: IdleWorkers::new(),
    }
  }

  pub(super) fn start_worker(pool: &Arc<Self>, index: usize) -> io::Result<()> {
    let worker = Worker::new(Arc::clone(pool), index);
    thread::Builder::new().name(format!("{}-{}", pool.name, index + 1)).spawn(move || worker.run()).map(drop)
  }

  pub(super) fn submit(&self, task: Task) -> Result<(), RejectedExecution> {
    let local = current_worker(self);
    let queue = local.map_or(&self.shared, |index| &self.local[index]);
    let mut queued = lock(queue);
    // The close check and publication are both under the queue lock. A
    // worker draining after close sees any submission that passed this check.
    if self.is_closed() {
      return Err(RejectedExecution::new(task));
    }
    let signal = local.is_none() || queued.is_empty();
    queued.push_back(task);
    drop(queued);
    self.idle.wake_one(signal);
    Ok(())
  }

  pub(super) fn close(&self) {
    self.closed.store(true, Ordering::Release);
    self.idle.wake_for_close();
  }

  pub(super) fn is_closed(&self) -> bool {
    self.closed.load(Ordering::Acquire)
  }

  pub(super) fn take_local(&self, index: usize) -> Option<Task> {
    lock(&self.local[index]).pop_front()
  }

  pub(super) fn take_shared(&self) -> Option<Task> {
    lock(&self.shared).pop_front()
  }

  pub(super) fn steal(&self, index: usize) -> Option<Task> {
    (1..self.local.len()).find_map(|offset| self.take_local((index + offset) % self.local.len()))
  }

  pub(super) fn has_work(&self) -> bool {
    let shared_work = !lock(&self.shared).is_empty();
    shared_work || self.local.iter().any(|queue| !lock(queue).is_empty())
  }

  pub(super) fn begin_search(&self) {
    self.idle.begin_search();
  }

  pub(super) fn end_search(&self) {
    if self.idle.leave_search() {
      // Publish before inspecting the search count, and recheck the queues
      // after relinquishing the last search reservation. This covers work
      // published after the final empty scan as well as work left after a claim.
      self.idle.wake_one(self.has_work());
    }
  }

  pub(super) fn park(&self, index: usize) -> bool {
    let registered = self.idle.register(index, &self.closed);
    self.end_search();
    if registered {
      self.idle.wait(index);
    }
    registered
  }
}
