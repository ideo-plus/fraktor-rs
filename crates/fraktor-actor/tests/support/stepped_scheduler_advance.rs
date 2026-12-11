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

//! Moving a stepped scheduler's clock, running every task that comes due.

use std::sync::Arc;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;

use super::stepped_scheduler::SteppedScheduler;

impl SteppedScheduler {
  /// Moves the clock by `amount` and runs every task that comes due.
  pub fn advance(&self, amount: Duration) {
    let target = self.state.lock().unwrap().now + amount;
    loop {
      let next = {
        let mut state = self.state.lock().unwrap();
        let due = state
          .entries
          .iter_mut()
          .filter(|entry| !entry.fired && !entry.cancel.is_cancelled() && entry.deadline <= target)
          .min_by_key(|entry| (entry.deadline, entry.id));
        match due {
          | Some(entry) => {
            entry.fired = true;
            let deadline = entry.deadline;
            let task = Arc::clone(&entry.task);
            state.now = state.now.max(deadline);
            Some(task)
          },
          | None => {
            state.now = target;
            None
          },
        }
      };
      match next {
        | Some(task) => task.run(),
        | None => return,
      }
    }
  }

  /// Moves the clock to the deadline of task `id`, running every task due by then.
  pub fn advance_to(&self, id: usize) {
    let wait = {
      let state = self.state.lock().unwrap();
      let entry = state.entries.iter().find(|entry| entry.id == id).expect("a scheduled task");
      entry.deadline.saturating_sub(state.now)
    };
    self.advance(wait);
  }
}
