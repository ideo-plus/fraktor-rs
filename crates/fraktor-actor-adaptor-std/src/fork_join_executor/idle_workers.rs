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

use std::mem::take;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::thread::{self, Thread};

use super::lock;
use super::scheduling_policy::should_wake;

pub(super) struct IdleWorkers {
  parked: Mutex<Vec<(usize, Thread)>>,
  searching: AtomicUsize,
}

impl IdleWorkers {
  pub(super) fn new() -> Self {
    Self { parked: Mutex::default(), searching: AtomicUsize::new(0) }
  }

  pub(super) fn begin_search(&self) {
    self.searching.fetch_add(1, Ordering::AcqRel);
  }

  pub(super) fn leave_search(&self) -> bool {
    self.searching.fetch_sub(1, Ordering::AcqRel) == 1
  }

  pub(super) fn register(&self, worker: usize, closed: &AtomicBool) -> bool {
    let mut parked = lock(&self.parked);
    if closed.load(Ordering::Acquire) {
      return false;
    }
    parked.push((worker, thread::current()));
    true
  }

  pub(super) fn wait(&self, worker: usize) {
    loop {
      thread::park();
      if !lock(&self.parked).iter().any(|(waiting, _)| *waiting == worker) {
        return;
      }
    }
  }

  pub(super) fn wake_one(&self, work_visible: bool) {
    if !should_wake(work_visible, 1, self.searching.load(Ordering::Acquire)) {
      return;
    }
    let ready = self.reserve_one(work_visible);
    if let Some((_, thread)) = ready {
      thread.unpark();
    }
  }

  fn reserve_one(&self, work_visible: bool) -> Option<(usize, Thread)> {
    let mut parked = lock(&self.parked);
    let searching = self.searching.load(Ordering::Acquire);
    if should_wake(work_visible, parked.len(), searching)
      && self.searching.compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire).is_ok()
    {
      parked.pop()
    } else {
      None
    }
  }

  pub(super) fn wake_for_close(&self) {
    let ready = {
      let mut parked = lock(&self.parked);
      // Every worker removed from the waiters owns one search reservation
      // before it can return from park, including during shutdown.
      self.searching.fetch_add(parked.len(), Ordering::AcqRel);
      take(&mut *parked)
    };
    for (_, thread) in ready {
      thread.unpark();
    }
  }
}
