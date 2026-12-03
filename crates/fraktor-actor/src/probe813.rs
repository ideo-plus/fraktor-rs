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

//! Measurement for #813, not to be merged: the inclusive time spent in named
//! sections of the spawn and stop paths, which case 11 of
//! `actor_system_spec.rs` reports.

/// The sections, by index.
pub const NAMES: [&str; 34] = [
  "driver.step",
  "driver.sleep",
  "weak.run_one",
  "executor.run_one",
  "run_task",
  "run_mailbox",
  "settle_after_run",
  "invoke",
  "invoke.receive",
  "system_invoke",
  "handle_create",
  "handle_terminate",
  "handle_terminate.stop_children_and_wait",
  "weak.spawn_child",
  "spawn_from_weak",
  "spawn_from_weak.checks",
  "verify_configuration",
  "build_actor_mailbox",
  "install_actor",
  "install_actor.tree_insert",
  "install_actor.commit",
  "install_actor.send_create",
  "spawn_from_weak.supervise",
  "finish_terminate",
  "finish_terminate.post_stop",
  "finish_terminate.function_refs",
  "finish_terminate.queued_to_dead_letters",
  "finish_terminate.parent",
  "finish_terminate.user_guardian",
  "finish_terminate.tell_watchers",
  "finish_terminate.unwatch",
  "finish_terminate.callbacks",
  "finish_terminate.remove_entry",
  "finish_terminate.guardian_progress",
];

pub(crate) const DRIVER_STEP: usize = 0;
pub(crate) const DRIVER_SLEEP: usize = 1;
pub(crate) const WEAK_RUN_ONE: usize = 2;
pub(crate) const EXECUTOR_RUN_ONE: usize = 3;
pub(crate) const RUN_TASK: usize = 4;
pub(crate) const RUN_MAILBOX: usize = 5;
pub(crate) const SETTLE_AFTER_RUN: usize = 6;
pub(crate) const INVOKE: usize = 7;
pub(crate) const INVOKE_RECEIVE: usize = 8;
pub(crate) const SYSTEM_INVOKE: usize = 9;
pub(crate) const HANDLE_CREATE: usize = 10;
pub(crate) const HANDLE_TERMINATE: usize = 11;
pub(crate) const HT_STOP_CHILDREN: usize = 12;
pub(crate) const WEAK_SPAWN_CHILD: usize = 13;
pub(crate) const SPAWN_FROM_WEAK: usize = 14;
pub(crate) const SPAWN_CHECKS: usize = 15;
pub(crate) const VERIFY_CONFIGURATION: usize = 16;
pub(crate) const BUILD_ACTOR_MAILBOX: usize = 17;
pub(crate) const INSTALL_ACTOR: usize = 18;
pub(crate) const INSTALL_TREE: usize = 19;
pub(crate) const INSTALL_COMMIT: usize = 20;
pub(crate) const INSTALL_SEND_CREATE: usize = 21;
pub(crate) const SPAWN_SUPERVISE: usize = 22;
pub(crate) const FINISH_TERMINATE: usize = 23;
pub(crate) const FT_POST_STOP: usize = 24;
pub(crate) const FT_FUNCTION_REFS: usize = 25;
pub(crate) const FT_QUEUED_TO_DEAD_LETTERS: usize = 26;
pub(crate) const FT_PARENT: usize = 27;
pub(crate) const FT_USER_GUARDIAN: usize = 28;
pub(crate) const FT_TELL_WATCHERS: usize = 29;
pub(crate) const FT_UNWATCH: usize = 30;
pub(crate) const FT_CALLBACKS: usize = 31;
pub(crate) const FT_REMOVE_ENTRY: usize = 32;
pub(crate) const FT_GUARDIAN_PROGRESS: usize = 33;

#[cfg(feature = "std")]
mod imp {
  use std::fmt::Write;
  use std::string::String;
  use std::sync::atomic::{AtomicU64, Ordering};
  use std::time::Instant;

  use super::NAMES;

  static NANOS: [AtomicU64; NAMES.len()] = [const { AtomicU64::new(0) }; NAMES.len()];
  static COUNTS: [AtomicU64; NAMES.len()] = [const { AtomicU64::new(0) }; NAMES.len()];

  /// Adds the time from its creation to its drop to its section.
  pub(crate) struct Span {
    id: usize,
    start: Instant,
  }

  impl Drop for Span {
    fn drop(&mut self) {
      let nanos = u64::try_from(self.start.elapsed().as_nanos()).unwrap_or(u64::MAX);
      NANOS[self.id].fetch_add(nanos, Ordering::Relaxed);
      COUNTS[self.id].fetch_add(1, Ordering::Relaxed);
    }
  }

  pub(crate) fn span(id: usize) -> Span {
    Span { id, start: Instant::now() }
  }

  /// Clears every section.
  pub fn reset() {
    for (nanos, count) in NANOS.iter().zip(COUNTS.iter()) {
      nanos.store(0, Ordering::Relaxed);
      count.store(0, Ordering::Relaxed);
    }
  }

  /// Returns one line per section: its name, how many times it ran, its
  /// total time and its mean time.
  #[must_use]
  pub fn report() -> String {
    let mut out = String::new();
    for ((name, nanos), count) in NAMES.iter().zip(NANOS.iter()).zip(COUNTS.iter()) {
      let nanos = nanos.load(Ordering::Relaxed);
      let count = count.load(Ordering::Relaxed);
      let mean = if count == 0 { 0.0 } else { nanos as f64 / count as f64 / 1000.0 };
      writeln!(
        out,
        "[probe813] {name:<42} count {count:>9} total {:>10.3} ms mean {mean:>9.3} us",
        nanos as f64 / 1_000_000.0
      )
      .ok();
    }
    out
  }
}

#[cfg(not(feature = "std"))]
mod imp {
  /// Records nothing in a `no_std` build.
  pub(crate) struct Span;

  pub(crate) fn span(_id: usize) -> Span {
    Span
  }
}

#[cfg(feature = "std")]
pub use imp::{report, reset};
pub(crate) use imp::span;
