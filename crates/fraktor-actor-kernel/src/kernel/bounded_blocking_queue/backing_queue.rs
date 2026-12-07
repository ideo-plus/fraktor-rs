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

//! The queue that a bounded blocking queue keeps its elements in.

use alloc::{collections::VecDeque, vec::Vec};

/// The queue that a [`BoundedBlockingQueue`](super::BoundedBlockingQueue)
/// wraps, the `java.util.Queue` that Pekko's `BoundedBlockingQueue` takes as
/// its `backing`. Only the queue that owns it calls it, one call at a time.
///
/// The methods are those of `java.util.Queue` and `java.util.Collection`
/// that `BoundedBlockingQueue` calls. As in Java, `is_empty` asks `size`
/// unless a queue gives it its own body.
pub trait BackingQueue<E> {
  /// Adds `element` at the tail, and returns whether it did
  /// (`Queue.offer`).
  fn offer(&mut self, element: E) -> bool;

  /// Takes the head, or `None` when the queue is empty (`Queue.poll`).
  fn poll(&mut self) -> Option<E>;

  /// Returns a copy of the head without taking it (`Queue.peek`).
  fn peek(&self) -> Option<E>
  where
    E: Clone;

  /// Returns how many elements the queue holds (`Collection.size`).
  fn size(&self) -> usize;

  /// Returns whether the queue holds no element (`Collection.isEmpty`).
  fn is_empty(&self) -> bool {
    self.size() == 0
  }

  /// Removes every element (`Collection.clear`).
  fn clear(&mut self);

  /// Removes the first element equal to `target`, and returns whether it
  /// found one (`Collection.remove`).
  fn remove(&mut self, target: &E) -> bool
  where
    E: PartialEq;

  /// Returns whether an element equals `target` (`Collection.contains`).
  fn contains(&self, target: &E) -> bool
  where
    E: PartialEq;

  /// Returns whether every one of `items` equals some element
  /// (`Collection.containsAll`).
  fn contains_all(&self, items: &[E]) -> bool
  where
    E: PartialEq,
  {
    items.iter().all(|item| self.contains(item))
  }

  /// Removes every element equal to one of `items`, and returns whether it
  /// removed any (`Collection.removeAll`).
  fn remove_all(&mut self, items: &[E]) -> bool
  where
    E: PartialEq;

  /// Removes every element equal to none of `items`, and returns whether it
  /// removed any (`Collection.retainAll`).
  fn retain_all(&mut self, items: &[E]) -> bool
  where
    E: PartialEq;

  /// Returns copies of the elements, head first (`Collection.toArray`).
  fn to_vec(&self) -> Vec<E>
  where
    E: Clone;

  /// Returns how many more elements the queue accepts, or `None` when it has
  /// no limit. Pekko asks `remainingCapacity` of a backing queue that is a
  /// `BlockingQueue`, and nothing of any other.
  fn remaining_capacity(&self) -> Option<usize> {
    None
  }

  /// Returns the address of the storage the queue keeps its elements in,
  /// which `drain_to` compares with that of the target, as Pekko compares
  /// the target with `backing` by `eq`. Two handles that share one storage
  /// return the same address.
  fn storage_address(&self) -> *const () {
    (self as *const Self).cast()
  }
}

impl<E> BackingQueue<E> for VecDeque<E> {
  fn offer(&mut self, element: E) -> bool {
    self.push_back(element);
    true
  }

  fn poll(&mut self) -> Option<E> {
    self.pop_front()
  }

  fn peek(&self) -> Option<E>
  where
    E: Clone,
  {
    self.front().cloned()
  }

  fn size(&self) -> usize {
    self.len()
  }

  fn clear(&mut self) {
    VecDeque::clear(self);
  }

  fn remove(&mut self, target: &E) -> bool
  where
    E: PartialEq,
  {
    match self.iter().position(|element| element == target) {
      | Some(at) => {
        drop(VecDeque::remove(self, at));
        true
      },
      | None => false,
    }
  }

  fn contains(&self, target: &E) -> bool
  where
    E: PartialEq,
  {
    VecDeque::contains(self, target)
  }

  fn remove_all(&mut self, items: &[E]) -> bool
  where
    E: PartialEq,
  {
    let before = self.len();
    self.retain(|element| !items.contains(element));
    self.len() != before
  }

  fn retain_all(&mut self, items: &[E]) -> bool
  where
    E: PartialEq,
  {
    let before = self.len();
    self.retain(|element| items.contains(element));
    self.len() != before
  }

  fn to_vec(&self) -> Vec<E>
  where
    E: Clone,
  {
    self.iter().cloned().collect()
  }
}
