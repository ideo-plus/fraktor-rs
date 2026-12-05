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

//! Supplementary unit tests for [`Index`](super::Index).
//!
//! Mirrors `org.apache.pekko.util.Index`.
//!
//! These pin behaviours the ported spec does not exercise: comparator
//! equality (not `Eq`) decides set membership and the deduplication of
//! `values`, `remove_key` on a missing key returns `None`, and user code the
//! index calls (the comparator and the keys' and values' trait
//! implementations) may read the same index (#1283).

use alloc::{string::String, vec::Vec};

mod index_mbt_test;

use super::Index;

#[test]
fn membership_uses_the_comparator_not_eq() {
  // The comparator compares absolute values, so 1 and -1 are the same member.
  let index: Index<String, i32> = Index::new(4, |a: &i32, b: &i32| a.abs().cmp(&b.abs()));
  assert!(index.put("k".into(), 1));
  assert!(!index.put("k".into(), -1));
  assert_eq!(index.value_iterator(&"k".into()), Vec::from([1]));
  assert!(index.remove(&"k".into(), &-1));
  assert!(index.is_empty());
}

#[test]
fn values_deduplicates_by_the_comparator() {
  let index: Index<String, i32> = Index::new(4, |a: &i32, b: &i32| a.abs().cmp(&b.abs()));
  index.put("a".into(), 1);
  index.put("b".into(), -1);
  index.put("b".into(), 2);
  // -1 is comparator-equal to the earlier 1, so it is dropped.
  assert_eq!(index.values(), Vec::from([1, 2]));
}

#[test]
fn remove_key_on_a_missing_key_returns_none() {
  let index: Index<String, i32> = Index::new(4, |a: &i32, b: &i32| a.cmp(b));
  assert_eq!(index.remove_key(&"missing".into()), None);
  index.put("k".into(), 1);
  assert_eq!(index.remove_key(&"missing".into()), None);
  assert_eq!(index.remove_key(&"k".into()), Some(Vec::from([1])));
}

#[test]
fn snapshots_do_not_observe_later_writes() {
  let index: Index<String, i32> = Index::new(4, |a: &i32, b: &i32| a.cmp(b));
  index.put("k".into(), 1);
  let snapshot = index.value_iterator(&"k".into());
  index.put("k".into(), 2);
  assert_eq!(snapshot, Vec::from([1]));
  assert_eq!(index.value_iterator(&"k".into()), Vec::from([1, 2]));
}

// Regression test for the PR #229 review: values and keys taken out by the
// remove methods and `clear` must be dropped after the lock is released, so
// a value whose `Drop` calls back into the same index does not deadlock on
// the non-reentrant spin lock. The watchdog turns a deadlock into a failure.
#[test]
fn removed_values_are_dropped_after_the_lock_is_released() {
  use std::{
    sync::{mpsc::channel, Arc, Weak},
    thread,
    time::Duration,
  };

  #[derive(Clone)]
  struct CallsBack {
    index: Weak<Index<String, CallsBack>>,
  }

  impl Drop for CallsBack {
    fn drop(&mut self) {
      if let Some(index) = self.index.upgrade() {
        let _ = index.is_empty();
      }
    }
  }

  let (sender, receiver) = channel();
  thread::spawn(move || {
    let index = Arc::new(Index::new(4, |a: &CallsBack, b: &CallsBack| {
      let _ = (a, b);
      core::cmp::Ordering::Equal
    }));
    let weak = Arc::downgrade(&index);
    index.put("k".into(), CallsBack { index: weak.clone() });
    assert!(index.remove(&"k".into(), &CallsBack { index: weak.clone() }));
    index.put("k".into(), CallsBack { index: weak.clone() });
    index.remove_value(&CallsBack { index: weak.clone() });
    index.put("k".into(), CallsBack { index: weak.clone() });
    assert!(index.remove_key(&"k".into()).is_some());
    index.put("k".into(), CallsBack { index: weak });
    index.clear();
    let _ = sender.send(());
  });
  receiver.recv_timeout(Duration::from_secs(30)).expect("a removed value was dropped under the lock");
}

/// Runs `scenario` on a thread of its own and fails when it does not finish
/// within 30 seconds, so that a spin on a lock the scenario already holds
/// fails instead of hanging.
fn finishes(scenario: impl FnOnce() + Send + 'static) {
  use std::{
    sync::mpsc::{channel, RecvTimeoutError},
    thread,
    time::Duration,
  };

  let (sender, receiver) = channel();
  thread::spawn(move || {
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(scenario));
    let _ = sender.send(outcome);
  });
  match receiver.recv_timeout(Duration::from_secs(30)) {
    | Ok(Ok(())) => {},
    | Ok(Err(payload)) => std::panic::resume_unwind(payload),
    | Err(RecvTimeoutError::Timeout) => panic!("the index did not return within 30 seconds"),
    | Err(RecvTimeoutError::Disconnected) => panic!("the scenario thread ended without a result"),
  }
}

/// A key or value whose trait implementations read the index it is in, once
/// the index is set, and count the reads.
mod reads_back {
  use core::{
    cmp::Ordering,
    sync::atomic::{AtomicUsize, Ordering as AtomicOrdering},
  };
  use std::sync::{Arc, OnceLock, Weak};

  use super::super::Index;

  /// The index the probes read, and how many reads came back.
  #[derive(Default)]
  pub(super) struct Target {
    pub(super) index: OnceLock<Weak<Index<Probe, Probe>>>,
    pub(super) reads: AtomicUsize,
  }

  impl Target {
    pub(super) fn read(&self) {
      if let Some(index) = self.index.get().and_then(Weak::upgrade) {
        let _ = index.is_empty();
        self.reads.fetch_add(1, AtomicOrdering::SeqCst);
      }
    }
  }

  /// Reads the target from `Clone`, `PartialEq` and `Ord`.
  pub(super) struct Probe {
    pub(super) id: u8,
    pub(super) target: Arc<Target>,
  }

  impl Clone for Probe {
    fn clone(&self) -> Self {
      self.target.read();
      Self { id: self.id, target: Arc::clone(&self.target) }
    }
  }

  impl PartialEq for Probe {
    fn eq(&self, other: &Self) -> bool {
      self.target.read();
      self.id == other.id
    }
  }

  impl Eq for Probe {}

  impl PartialOrd for Probe {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
      Some(self.cmp(other))
    }
  }

  impl Ord for Probe {
    fn cmp(&self, other: &Self) -> Ordering {
      self.target.read();
      self.id.cmp(&other.id)
    }
  }

  /// An index of probes whose comparator also reads the index.
  pub(super) fn index(target: &Arc<Target>) -> Arc<Index<Probe, Probe>> {
    let in_comparator = Arc::clone(target);
    let index = Arc::new(Index::new(4, move |a: &Probe, b: &Probe| {
      in_comparator.read();
      a.id.cmp(&b.id)
    }));
    assert!(target.index.set(Arc::downgrade(&index)).is_ok(), "the target is set once");
    index
  }
}

// #1283: the comparator, and the keys' and values' `Ord`, `PartialEq` and
// `Clone`, read the same index from inside every method. Before the fix they
// ran under the index's lock, and the read spun on it forever.
#[test]
fn user_code_may_read_the_same_index_from_every_method() {
  finishes(|| {
    use std::sync::Arc;

    use reads_back::{Probe, Target};

    let target = Arc::new(Target::default());
    let index = reads_back::index(&target);
    let probe = |id: u8| Probe { id, target: Arc::clone(&target) };

    assert!(index.put(probe(1), probe(10)));
    assert!(index.put(probe(1), probe(20)));
    assert!(!index.put(probe(1), probe(20)));
    assert!(index.put(probe(2), probe(10)));
    assert_eq!(index.value_iterator(&probe(1)).iter().map(|value| value.id).collect::<Vec<_>>(), [10, 20]);
    assert_eq!(index.values().iter().map(|value| value.id).collect::<Vec<_>>(), [10, 20]);
    assert_eq!(index.keys().iter().map(|key| key.id).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(index.find_value(&probe(1), |value| value.id == 20).map(|value| value.id), Some(20));
    let mut pairs = Vec::new();
    index.for_each(|key, value| pairs.push((key.id, value.id)));
    assert_eq!(pairs, [(1, 10), (1, 20), (2, 10)]);
    assert!(index.remove(&probe(1), &probe(10)));
    index.remove_value(&probe(10));
    assert_eq!(
      index.remove_key(&probe(1)).map(|values| values.iter().map(|value| value.id).collect::<Vec<_>>()),
      Some(Vec::from([20]))
    );
    assert!(index.is_empty());
    index.put(probe(3), probe(30));
    index.clear();
    assert!(index.is_empty());
    assert!(target.reads.load(core::sync::atomic::Ordering::SeqCst) > 0, "the probes read the index");
  });
}

// #1283: a write from the comparator is published, and the enclosing write
// runs again on the table that includes it, so neither is lost.
#[test]
fn a_write_from_the_comparator_is_kept_and_the_enclosing_write_runs_again() {
  finishes(|| {
    use core::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, OnceLock, Weak};

    let slot: Arc<OnceLock<Weak<Index<i32, i32>>>> = Arc::new(OnceLock::new());
    let in_comparator = Arc::clone(&slot);
    let written = AtomicBool::new(false);
    let index = Arc::new(Index::new(4, move |a: &i32, b: &i32| {
      if let Some(index) = in_comparator.get().and_then(Weak::upgrade) {
        if !written.swap(true, Ordering::SeqCst) {
          index.put(2, 99);
        }
      }
      a.cmp(b)
    }));
    index.put(1, 10);
    assert!(slot.set(Arc::downgrade(&index)).is_ok());
    assert!(index.put(1, 20));
    assert_eq!(index.value_iterator(&1), [10, 20]);
    assert_eq!(index.value_iterator(&2), [99]);
  });
}
