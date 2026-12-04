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

//! Unit tests for [`StdLockFactory`](super::StdLockFactory).

use std::panic;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;

use fraktor_actor_port::sync::{LockFactory, RawLock};

use super::StdLockFactory;

#[test]
fn each_call_runs_the_section_once() {
  let lock = StdLockFactory.new_lock();
  let runs = AtomicU32::new(0);

  lock.lock(&mut || {
    runs.fetch_add(1, Ordering::SeqCst);
  });

  assert_eq!(runs.load(Ordering::SeqCst), 1);
}

// The unwind poisons the mutex; the lock ignores the poison and the next
// section runs.
#[test]
fn a_section_that_panics_does_not_stop_the_next_one() {
  let lock = StdLockFactory.new_lock();

  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| lock.lock(&mut || panic!("inside the section"))));
  let ran = AtomicBool::new(false);
  lock.lock(&mut || ran.store(true, Ordering::SeqCst));

  assert!(unwound.is_err());
  assert!(ran.load(Ordering::SeqCst));
}

#[test]
fn two_sections_never_overlap() {
  let lock: Arc<dyn RawLock> = Arc::from(StdLockFactory.new_lock());
  let inside = Arc::new(AtomicU32::new(0));
  let overlaps = Arc::new(AtomicU32::new(0));
  let workers: std::vec::Vec<_> = (0..8)
    .map(|_| {
      let (lock, inside, overlaps) = (Arc::clone(&lock), Arc::clone(&inside), Arc::clone(&overlaps));
      thread::spawn(move || {
        for _ in 0..2_000 {
          lock.lock(&mut || {
            if inside.fetch_add(1, Ordering::SeqCst) != 0 {
              overlaps.fetch_add(1, Ordering::SeqCst);
            }
            inside.fetch_sub(1, Ordering::SeqCst);
          });
        }
      })
    })
    .collect();
  for worker in workers {
    worker.join().expect("a worker");
  }

  assert_eq!(overlaps.load(Ordering::SeqCst), 0);
}
