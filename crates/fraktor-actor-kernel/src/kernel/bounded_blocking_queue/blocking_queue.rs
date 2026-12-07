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

//! A queue of limited capacity that wraps a backing queue and lets its
//! callers wait for room and for elements.

use alloc::{boxed::Box, vec::Vec};
use core::{hint, marker::PhantomData, time::Duration};

use fraktor_actor_port::{execution_host, sync::LockFactory, QueueCondition, QueueConditionFactory};

use super::{backing_queue::BackingQueue, drain_target::DrainTarget, snapshot_iterator::BoundedBlockingQueueIterator};
use crate::kernel::sync::{LockCell, OwnerRecord};

/// Pekko's `org.apache.pekko.util.BoundedBlockingQueue`: wraps a
/// [`BackingQueue`] and turns it into a blocking queue that holds at most
/// `max_capacity` elements.
///
/// Pekko guards the backing queue with a `ReentrantLock` and calls it, and
/// the equality of the elements, while it holds the lock. A kernel lock runs
/// no code of the caller's inside its section (invariant I16), so this queue
/// guards the backing queue by handing it out instead: a caller takes it out
/// of its cell, works on it outside every lock, and puts it back. A caller
/// that finds it taken waits until it is back. This hand-off is the queue's
/// lock: the backing queue, the equality of the elements, and the conditions
/// `not_empty` and `not_full` are called only by the caller that holds it, in
/// the order Pekko calls them under its lock.
///
/// A caller that holds the queue and calls it again, from the backing queue,
/// an element's equality, or a drain target, panics: the hand-off is not
/// re-entrant, where Pekko's lock is.
///
/// Waits go through the two [`QueueCondition`]s, which let go of the queue
/// while they wait, as Java's `Condition.await` lets go of the lock.
///
/// Pekko throws `IllegalArgumentException`, `NullPointerException`, and
/// `IllegalStateException` where its callers break its contract; this queue
/// panics in the same places.
pub struct BoundedBlockingQueue<E, B> {
  max_capacity: usize,
  backing: LockCell<Option<B>>,
  holder: OwnerRecord,
  not_empty: Box<dyn QueueCondition>,
  not_full: Box<dyn QueueCondition>,
  elements: PhantomData<fn(E) -> E>,
}

/// The backing queue while a caller holds it. Dropping it puts the backing
/// queue back, also when the caller unwinds.
struct Holding<'a, E, B> {
  queue: &'a BoundedBlockingQueue<E, B>,
  backing: Option<B>,
}

impl<E, B> Holding<'_, E, B> {
  fn get(&self) -> &B {
    self.backing.as_ref().expect("the holder keeps the backing queue until it lets go")
  }

  fn get_mut(&mut self) -> &mut B {
    self.backing.as_mut().expect("the holder keeps the backing queue until it lets go")
  }
}

impl<E, B> Drop for Holding<'_, E, B> {
  fn drop(&mut self) {
    if let Some(backing) = self.backing.take() {
      self.queue.holder.clear();
      self.queue.backing.with(|slot| *slot = Some(backing));
    }
  }
}

impl<E, B: BackingQueue<E>> BoundedBlockingQueue<E, B> {
  /// Wraps `backing` in a queue that holds at most `max_capacity` elements,
  /// with a lock from `locks` and the conditions `not_empty` and `not_full`
  /// from `conditions`, in that order.
  ///
  /// # Panics
  ///
  /// Panics, as Pekko throws `IllegalArgumentException`, when `backing` is
  /// `None` (Pekko's `null`), when it holds an element, when `max_capacity`
  /// is zero, and when it has a limit below `max_capacity`.
  pub fn new(
    max_capacity: usize,
    backing: Option<B>,
    locks: &dyn LockFactory,
    conditions: &dyn QueueConditionFactory,
  ) -> Self {
    let not_empty = conditions.new_condition();
    let not_full = conditions.new_condition();
    Self::with_conditions(max_capacity, backing, locks, not_empty, not_full)
  }

  /// Wraps `backing` as [`new`](Self::new) does, with the given conditions,
  /// as a subclass of Pekko's queue overrides `createNotEmptyCondition` and
  /// `createNotFullCondition`.
  ///
  /// # Panics
  ///
  /// Panics in the cases [`new`](Self::new) names.
  pub fn with_conditions(
    max_capacity: usize,
    backing: Option<B>,
    locks: &dyn LockFactory,
    not_empty: Box<dyn QueueCondition>,
    not_full: Box<dyn QueueCondition>,
  ) -> Self {
    let Some(backing) = backing else {
      panic!("Backing Queue may not be null");
    };
    // The order of the checks is Pekko's, which differs between a backing
    // queue that is a `BlockingQueue` and one that is not.
    match backing.remaining_capacity() {
      | Some(remaining) => {
        assert!(max_capacity > 0, "requirement failed: maxCapacity must be positive");
        assert!(backing.size() == 0, "requirement failed: the backing queue must be empty");
        assert!(remaining >= max_capacity, "requirement failed: the backing queue must have room for maxCapacity");
      },
      | None => {
        assert!(backing.size() == 0, "requirement failed: the backing queue must be empty");
        assert!(max_capacity > 0, "requirement failed: maxCapacity must be positive");
      },
    }
    Self {
      max_capacity,
      backing: LockCell::new(locks.new_lock(), "BoundedBlockingQueue::backing", Some(backing)),
      holder: OwnerRecord::new(),
      not_empty,
      not_full,
      elements: PhantomData,
    }
  }

  /// Returns the most elements the queue holds.
  #[must_use]
  pub const fn max_capacity(&self) -> usize {
    self.max_capacity
  }

  fn hold(&self) -> Holding<'_, E, B> {
    let context = OwnerRecord::caller();
    loop {
      if let Some(backing) = self.backing.with(Option::take) {
        self.holder.record(context);
        return Holding { queue: self, backing: Some(backing) };
      }
      assert!(
        !self.holder.is_held_by(context),
        "BoundedBlockingQueue: re-entrant use by the caller that holds the queue"
      );
      hint::spin_loop();
    }
  }

  /// Takes the queue back after a timed wait, and charges the time that took
  /// to `remaining`, as Java's `awaitNanos` counts the time it takes to get
  /// the lock back. The time is read on the host's wait clock; a host without
  /// one charges nothing.
  fn hold_again(&self, remaining: Duration) -> (Holding<'_, E, B>, Duration) {
    let host = execution_host();
    let start = host.wait_time();
    let held = self.hold();
    let taken = match (start, host.wait_time()) {
      | (Some(start), Some(end)) => end.saturating_sub(start),
      | _ => Duration::ZERO,
    };
    (held, remaining.saturating_sub(taken))
  }

  /// Adds `element`, waiting for room as long as the queue is full
  /// (`put`).
  ///
  /// # Panics
  ///
  /// Panics when the backing queue refuses the element although it is not
  /// full (Pekko's `require(backing.offer(e))`).
  pub fn put(&self, element: E) {
    let mut held = self.hold();
    loop {
      if held.get().size() < self.max_capacity {
        assert!(held.get_mut().offer(element), "requirement failed: the backing queue refused an element");
        self.not_empty.signal();
        return;
      }
      let ticket = self.not_full.enroll();
      drop(held);
      self.not_full.await_signal(ticket);
      held = self.hold();
    }
  }

  /// Takes the head, waiting for an element as long as the queue is empty
  /// (`take`).
  ///
  /// # Panics
  ///
  /// Panics when the backing queue says it is not empty but gives no element
  /// (Pekko's `require(e ne null)`).
  pub fn take(&self) -> E {
    let mut held = self.hold();
    loop {
      if !held.get().is_empty() {
        let element =
          held.get_mut().poll().expect("requirement failed: a backing queue that is not empty gives an element");
        self.not_full.signal();
        return element;
      }
      let ticket = self.not_empty.enroll();
      drop(held);
      self.not_empty.await_signal(ticket);
      held = self.hold();
    }
  }

  /// Adds `element` when the queue has room, without waiting, and hands it
  /// back when the queue is full (`offer`, whose `false` this `Err` is).
  ///
  /// # Errors
  ///
  /// Returns `element` when the queue is full.
  ///
  /// # Panics
  ///
  /// Panics when the backing queue refuses the element although it is not
  /// full.
  pub fn offer(&self, element: E) -> Result<(), E> {
    let mut held = self.hold();
    if held.get().size() == self.max_capacity {
      return Err(element);
    }
    assert!(held.get_mut().offer(element), "requirement failed: the backing queue refused an element");
    self.not_empty.signal();
    Ok(())
  }

  /// Adds `element`, waiting for room for at most `timeout`, and hands it
  /// back when the time runs out first (`offer(e, timeout, unit)`).
  ///
  /// # Errors
  ///
  /// Returns `element` when the queue is still full when `timeout` has
  /// passed.
  ///
  /// # Panics
  ///
  /// Panics when the backing queue refuses the element although it is not
  /// full.
  pub fn offer_timeout(&self, element: E, timeout: Duration) -> Result<(), E> {
    let mut remaining = timeout;
    let mut held = self.hold();
    loop {
      if held.get().size() < self.max_capacity {
        assert!(held.get_mut().offer(element), "requirement failed: the backing queue refused an element");
        self.not_empty.signal();
        return Ok(());
      }
      if remaining.is_zero() {
        return Err(element);
      }
      let ticket = self.not_full.enroll();
      drop(held);
      remaining = self.not_full.await_signal_for(ticket, remaining);
      (held, remaining) = self.hold_again(remaining);
    }
  }

  /// Takes the head, waiting for an element for at most `timeout`, and
  /// returns `None` (Pekko's `null`) when the time runs out first
  /// (`poll(timeout, unit)`). It asks the backing queue before it waits.
  pub fn poll_timeout(&self, timeout: Duration) -> Option<E> {
    let mut remaining = timeout;
    let mut held = self.hold();
    loop {
      if let Some(element) = held.get_mut().poll() {
        self.not_full.signal();
        return Some(element);
      }
      if remaining.is_zero() {
        return None;
      }
      let ticket = self.not_empty.enroll();
      drop(held);
      remaining = self.not_empty.await_signal_for(ticket, remaining);
      (held, remaining) = self.hold_again(remaining);
    }
  }

  /// Takes the head without waiting, or returns `None` (Pekko's `null`)
  /// when the queue is empty (`poll`).
  pub fn poll(&self) -> Option<E> {
    let mut held = self.hold();
    let element = held.get_mut().poll()?;
    self.not_full.signal();
    Some(element)
  }

  /// Removes the first element equal to `target`, and returns whether it
  /// found one (`remove`).
  pub fn remove(&self, target: &E) -> bool
  where
    E: PartialEq,
  {
    let mut held = self.hold();
    if held.get_mut().remove(target) {
      self.not_full.signal();
      true
    } else {
      false
    }
  }

  /// Returns whether an element equals `target` (`contains`).
  pub fn contains(&self, target: &E) -> bool
  where
    E: PartialEq,
  {
    self.hold().get().contains(target)
  }

  /// Removes every element, and wakes every caller waiting for room
  /// (`clear`).
  pub fn clear(&self) {
    let mut held = self.hold();
    held.get_mut().clear();
    self.not_full.signal_all();
  }

  /// Returns how many more elements the queue accepts (`remainingCapacity`).
  #[must_use]
  pub fn remaining_capacity(&self) -> usize {
    self.max_capacity.saturating_sub(self.hold().get().size())
  }

  /// Returns how many elements the queue holds (`size`).
  #[must_use]
  pub fn len(&self) -> usize {
    self.hold().get().size()
  }

  /// Returns whether the queue holds no element (`isEmpty`).
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.hold().get().is_empty()
  }

  /// Returns a copy of the head without taking it, or `None` (Pekko's
  /// `null`) when the queue is empty (`peek`).
  #[must_use]
  pub fn peek(&self) -> Option<E>
  where
    E: Clone,
  {
    self.hold().get().peek()
  }

  /// Moves every element into `target`, head first, and returns how many it
  /// moved (`drainTo(c)`).
  ///
  /// # Panics
  ///
  /// Panics when `target` is `None` (Pekko's `null`, a
  /// `NullPointerException`), and when its storage is this queue or its
  /// backing queue (an `IllegalArgumentException`).
  pub fn drain_to(&self, target: Option<&mut dyn DrainTarget<E>>) -> usize {
    self.drain_to_max(target, usize::MAX)
  }

  /// Moves at most `max_elements` elements into `target`, head first, and
  /// returns how many it moved (`drainTo(c, maxElements)`). Wakes every
  /// caller waiting for room when it moved any.
  ///
  /// # Panics
  ///
  /// Panics in the cases [`drain_to`](Self::drain_to) names.
  pub fn drain_to_max(&self, target: Option<&mut dyn DrainTarget<E>>, max_elements: usize) -> usize {
    let Some(target) = target else {
      panic!("drainTo: the target collection may not be null");
    };
    assert!(
      target.storage_address() != (self as *const Self).cast(),
      "drainTo: the target collection may not be the queue itself"
    );
    let mut held = self.hold();
    assert!(
      target.storage_address() != held.get().storage_address(),
      "drainTo: the target collection may not be the backing queue"
    );
    if max_elements == 0 {
      return 0;
    }
    let mut drained = 0;
    while drained < max_elements {
      let Some(element) = held.get_mut().poll() else {
        break;
      };
      target.add(element);
      drained += 1;
    }
    if drained > 0 {
      self.not_full.signal_all();
    }
    drained
  }

  /// Returns whether every one of `items` equals some element
  /// (`containsAll`).
  pub fn contains_all(&self, items: &[E]) -> bool
  where
    E: PartialEq,
  {
    self.hold().get().contains_all(items)
  }

  /// Removes every element equal to one of `items`, and returns whether it
  /// removed any (`removeAll`). When it did, it wakes a caller waiting for
  /// room if the queue has room, and one waiting for an element if it holds
  /// any.
  pub fn remove_all(&self, items: &[E]) -> bool
  where
    E: PartialEq,
  {
    let mut held = self.hold();
    if !held.get_mut().remove_all(items) {
      return false;
    }
    self.signal_after_bulk_removal(held.get().size());
    true
  }

  /// Removes every element equal to none of `items`, and returns whether it
  /// removed any (`retainAll`). It wakes callers as
  /// [`remove_all`](Self::remove_all) does.
  pub fn retain_all(&self, items: &[E]) -> bool
  where
    E: PartialEq,
  {
    let mut held = self.hold();
    if !held.get_mut().retain_all(items) {
      return false;
    }
    self.signal_after_bulk_removal(held.get().size());
    true
  }

  fn signal_after_bulk_removal(&self, size: usize) {
    if size < self.max_capacity {
      self.not_full.signal();
    }
    if size > 0 {
      self.not_empty.signal();
    }
  }

  /// Returns copies of the elements, head first (`toArray`).
  #[must_use]
  pub fn to_vec(&self) -> Vec<E>
  where
    E: Clone,
  {
    self.hold().get().to_vec()
  }

  /// Returns an iterator over copies of the elements the queue holds now,
  /// head first (`iterator`). Its [`remove`](BoundedBlockingQueueIterator::remove)
  /// removes from the queue the element `next` returned last.
  #[must_use]
  pub fn iterator(&self) -> BoundedBlockingQueueIterator<'_, E, B>
  where
    E: Clone,
  {
    BoundedBlockingQueueIterator::new(self, self.to_vec())
  }

  /// Removes the first element equal to `target`, and wakes a caller waiting
  /// for room when it found one: the body of the iterator's `remove`.
  pub(super) fn remove_iterated(&self, target: &E)
  where
    E: PartialEq,
  {
    let mut held = self.hold();
    if held.get_mut().remove(target) {
      self.not_full.signal();
    }
  }
}

/// A queue as the target of a drain adds with `offer`, as Java's
/// `AbstractQueue.add` does, so that `drain_to` can be handed the queue
/// itself, which it refuses.
impl<E, B: BackingQueue<E>> DrainTarget<E> for &BoundedBlockingQueue<E, B> {
  fn add(&mut self, element: E) {
    assert!(self.offer(element).is_ok(), "Queue full");
  }

  fn storage_address(&self) -> *const () {
    (*self as *const BoundedBlockingQueue<E, B>).cast()
  }
}
