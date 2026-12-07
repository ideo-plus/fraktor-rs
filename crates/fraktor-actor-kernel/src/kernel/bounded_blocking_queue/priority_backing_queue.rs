// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A backing queue that keeps its elements in priority order.

use alloc::{collections::BinaryHeap, vec::Vec};
use core::cmp::{Ordering, Reverse};

use super::backing_queue::BackingQueue;

/// A [`BackingQueue`] whose head is its least element, `java.util.PriorityQueue`
/// as `BoundedPriorityMailbox` wraps it, or, when stable, Pekko's
/// `StablePriorityQueue` as `BoundedStablePriorityMailbox` wraps it: equal
/// elements then leave in the order they came (`PriorityQueueStabilizer`).
/// Without stability the order of equal elements is unspecified, as in Java.
pub struct PriorityBackingQueue<E> {
  entries: BinaryHeap<Reverse<Ranked<E>>>,
  next_seq: u64,
  stable: bool,
}

/// An element with the number of its arrival, Pekko's
/// `PriorityQueueStabilizer.WrappedElement`.
struct Ranked<E> {
  element: E,
  seq: u64,
}

impl<E: Ord> PartialEq for Ranked<E> {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl<E: Ord> Eq for Ranked<E> {}

impl<E: Ord> PartialOrd for Ranked<E> {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl<E: Ord> Ord for Ranked<E> {
  // `WrappedElementComparator`: the element first, then the arrival.
  fn cmp(&self, other: &Self) -> Ordering {
    self.element.cmp(&other.element).then(self.seq.cmp(&other.seq))
  }
}

impl<E: Ord> PriorityBackingQueue<E> {
  /// Creates an empty queue in which equal elements leave in no particular
  /// order (`java.util.PriorityQueue`).
  #[must_use]
  pub const fn new() -> Self {
    Self { entries: BinaryHeap::new(), next_seq: 0, stable: false }
  }

  /// Creates an empty queue in which equal elements leave in the order they
  /// came (`StablePriorityQueue`).
  #[must_use]
  pub const fn stable() -> Self {
    Self { entries: BinaryHeap::new(), next_seq: 0, stable: true }
  }

  fn rebuild(&mut self, mut keep: impl FnMut(&E) -> bool) -> bool {
    let before = self.entries.len();
    let entries = core::mem::take(&mut self.entries);
    self.entries = entries.into_iter().filter(|Reverse(ranked)| keep(&ranked.element)).collect();
    self.entries.len() != before
  }
}

impl<E: Ord> Default for PriorityBackingQueue<E> {
  fn default() -> Self {
    Self::new()
  }
}

impl<E: Ord> BackingQueue<E> for PriorityBackingQueue<E> {
  fn offer(&mut self, element: E) -> bool {
    let seq = if self.stable { self.next_seq } else { 0 };
    self.next_seq = self.next_seq.wrapping_add(1);
    self.entries.push(Reverse(Ranked { element, seq }));
    true
  }

  fn poll(&mut self) -> Option<E> {
    self.entries.pop().map(|Reverse(ranked)| ranked.element)
  }

  fn peek(&self) -> Option<E>
  where
    E: Clone,
  {
    self.entries.peek().map(|Reverse(ranked)| ranked.element.clone())
  }

  fn size(&self) -> usize {
    self.entries.len()
  }

  fn clear(&mut self) {
    self.entries.clear();
  }

  fn remove(&mut self, target: &E) -> bool
  where
    E: PartialEq,
  {
    let mut found = false;
    self.rebuild(|element| {
      if !found && element == target {
        found = true;
        return false;
      }
      true
    })
  }

  fn contains(&self, target: &E) -> bool
  where
    E: PartialEq,
  {
    self.entries.iter().any(|Reverse(ranked)| ranked.element == *target)
  }

  fn remove_all(&mut self, items: &[E]) -> bool
  where
    E: PartialEq,
  {
    self.rebuild(|element| !items.contains(element))
  }

  fn retain_all(&mut self, items: &[E]) -> bool
  where
    E: PartialEq,
  {
    self.rebuild(|element| items.contains(element))
  }

  /// Returns copies of the elements in the order `poll` takes them.
  fn to_vec(&self) -> Vec<E>
  where
    E: Clone,
  {
    let mut ranked: Vec<&Ranked<E>> = self.entries.iter().map(|Reverse(ranked)| ranked).collect();
    ranked.sort();
    ranked.into_iter().map(|ranked| ranked.element.clone()).collect()
  }
}
