// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A buffer of messages that a behavior keeps aside.

use alloc::{collections::VecDeque, sync::Arc, vec::Vec};
use core::fmt;

use spin::{Mutex, MutexGuard};

use crate::{behavior::Behavior, context::ActorContext, stash::StashOverflowException};

/// The messages of a buffer and the unstash it is in.
///
/// Each message sits behind its own lock, so that the buffer is only locked
/// to copy the handles: `Clone` and `PartialEq` of a message run after the
/// buffer's lock is released, so they may use the buffer, and a message only
/// has to be `Send` for the buffer to be `Send` and `Sync`.
struct StashState<T: 'static> {
  messages: VecDeque<Arc<Mutex<T>>>,
  capacity: usize,
  /// The behavior of the unstash in progress, which a nested unstash that
  /// starts with `same` continues with.
  unstashing: Option<Behavior<T>>,
}

/// A bounded FIFO buffer of messages that a behavior stashes to handle later.
///
/// Mirrors `org.apache.pekko.actor.typed.scaladsl.StashBuffer` and its
/// implementation `StashBufferImpl`. A behavior that unstashes may stash into
/// or clear the same buffer while it handles an unstashed message, so the
/// buffer is a handle that clones share. The buffer is only locked to read or
/// change its messages, never while a behavior runs.
pub struct StashBuffer<T: 'static> {
  state: Arc<Mutex<StashState<T>>>,
}

impl<T: 'static> StashBuffer<T> {
  /// Creates an empty buffer that holds up to `capacity` messages.
  ///
  /// Mirrors `StashBuffer(ctx, capacity)`.
  pub fn new(capacity: usize) -> Self {
    let state = StashState { messages: VecDeque::new(), capacity, unstashing: None };
    Self { state: Arc::new(Mutex::new(state)) }
  }

  /// Returns whether the buffer holds no message.
  pub fn is_empty(&self) -> bool {
    self.lock().messages.is_empty()
  }

  /// Returns whether the buffer holds a message.
  pub fn non_empty(&self) -> bool {
    !self.is_empty()
  }

  /// Returns the number of messages in the buffer.
  pub fn size(&self) -> usize {
    self.lock().messages.len()
  }

  /// Returns how many messages the buffer can hold.
  pub fn capacity(&self) -> usize {
    self.lock().capacity
  }

  /// Returns whether the buffer holds as many messages as it can.
  pub fn is_full(&self) -> bool {
    let state = self.lock();
    state.messages.len() == state.capacity
  }

  /// Adds `message` at the tail of the buffer.
  ///
  /// # Panics
  ///
  /// Panics with the message of [`StashOverflowException`] when the buffer is
  /// full, as Pekko throws it; the buffer stays as it was.
  pub fn stash(&self, message: T) -> &Self {
    if let Err(overflow) = self.try_stash(message) {
      panic!("{overflow}");
    }
    self
  }

  /// Adds `message` at the tail of the buffer, or answers why it does not
  /// fit.
  ///
  /// # Errors
  ///
  /// Returns [`StashOverflowException`] when the buffer is full; the buffer
  /// stays as it was.
  pub fn try_stash(&self, message: T) -> Result<(), StashOverflowException> {
    let mut state = self.lock();
    if state.messages.len() == state.capacity {
      return Err(StashOverflowException::new::<T>(state.capacity));
    }
    state.messages.push_back(Arc::new(Mutex::new(message)));
    Ok(())
  }

  /// Removes every message from the buffer.
  pub fn clear(&self) {
    let cleared = core::mem::take(&mut self.lock().messages);
    drop(cleared);
  }

  /// Returns whether the buffer holds `message`.
  pub fn contains(&self, message: &T) -> bool
  where
    T: PartialEq,
  {
    self.snapshot().iter().any(|stashed| *stashed.lock() == *message)
  }

  /// Returns the oldest message, or `None` when the buffer is empty.
  ///
  /// Pekko's `head` throws `NoSuchElementException` on an empty buffer.
  pub fn head(&self) -> Option<T>
  where
    T: Clone,
  {
    let head = self.lock().messages.front().cloned();
    head.map(|message| message.lock().clone())
  }

  /// Calls `f` with each message, oldest first.
  ///
  /// `f` sees the messages the buffer held when this was called, and may use
  /// the buffer itself.
  pub fn for_each(&self, mut f: impl FnMut(&T))
  where
    T: Clone,
  {
    for message in self.copies() {
      f(&message);
    }
  }

  /// Returns whether `predicate` holds for a message, testing the oldest
  /// first.
  pub fn exists(&self, predicate: impl FnMut(&T) -> bool) -> bool
  where
    T: Clone,
  {
    self.copies().iter().any(predicate)
  }

  /// Lets `behavior` handle every message the buffer holds now, oldest first,
  /// and returns the behavior that results.
  ///
  /// Mirrors `StashBuffer.unstashAll`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::unstash`] does.
  pub fn unstash_all(&self, ctx: &mut dyn ActorContext<T>, behavior: Behavior<T>) -> Behavior<T>
  where
    T: Clone,
  {
    let size = self.size();
    self.unstash(ctx, behavior, size, |message| message)
  }

  /// Lets `behavior` handle at most `number_of_messages` messages, oldest
  /// first, each passed through `wrap`, and returns the behavior that
  /// results.
  ///
  /// Mirrors `StashBuffer.unstash`. The number is fixed when this is called:
  /// at most the messages the buffer holds then. The call takes the head of
  /// the buffer each time, so a message the behavior stashes while it handles
  /// one goes behind the messages already there and usually waits for the
  /// next call. The buffer is checked before each message, so a clear stops
  /// the call; but when the behavior clears the buffer and then stashes, the
  /// call goes on with what it stashed, until it has taken its number. When
  /// the behavior stops, the messages this call would still have taken go to
  /// the dead letters.
  ///
  /// # Panics
  ///
  /// Panics when `behavior` starts as `unhandled`, and with the panic of a
  /// behavior that fails.
  pub fn unstash(
    &self,
    ctx: &mut dyn ActorContext<T>,
    behavior: Behavior<T>,
    number_of_messages: usize,
    wrap: impl Fn(T) -> T,
  ) -> Behavior<T>
  where
    T: Clone,
  {
    if self.is_empty() {
      return behavior;
    }
    let _progress = UnstashProgress::enter(self);
    let count = number_of_messages.min(self.size());
    self.interpret_unstashed(ctx, behavior, count, &wrap)
  }

  fn interpret_unstashed(
    &self,
    ctx: &mut dyn ActorContext<T>,
    behavior: Behavior<T>,
    count: usize,
    wrap: &dyn Fn(T) -> T,
  ) -> Behavior<T>
  where
    T: Clone,
  {
    let mut remaining = count;
    let started = behavior.start(ctx);
    if started.is_unhandled() {
      panic!("Cannot unstash with unhandled as starting behavior");
    }
    let initial = if started.is_same() {
      let unstashing = self.lock().unstashing.clone();
      unstashing.unwrap_or_else(|| ctx.current_behavior())
    } else {
      started.clone()
    };
    if !initial.is_alive() {
      self.send_rest_to_dead_letters(ctx, remaining, wrap);
      return started;
    }
    let mut current = initial;
    loop {
      let started = current.start(ctx);
      let previous = self.lock().unstashing.replace(started.clone());
      drop(previous);
      if !started.is_alive() || remaining == 0 {
        return started;
      }
      let Some(stashed) = self.take_head() else {
        return started;
      };
      remaining -= 1;
      let message = wrap(stashed);
      let result = started.interpret_message(ctx, message.clone());
      let next = if result.is_same() {
        started.clone()
      } else if result.is_unhandled() {
        ctx.on_unhandled(message);
        started.clone()
      } else {
        result
      };
      if !next.is_alive() {
        self.send_rest_to_dead_letters(ctx, remaining, wrap);
        return next;
      }
      current = next.canonicalize(&started, ctx);
    }
  }

  fn send_rest_to_dead_letters(&self, ctx: &mut dyn ActorContext<T>, mut remaining: usize, wrap: &dyn Fn(T) -> T)
  where
    T: Clone,
  {
    while remaining > 0 {
      let Some(stashed) = self.take_head() else {
        return;
      };
      remaining -= 1;
      ctx.send_to_dead_letters(wrap(stashed));
    }
  }

  /// Removes the oldest message; it is cloned only while a snapshot still
  /// shares it.
  fn take_head(&self) -> Option<T>
  where
    T: Clone,
  {
    let head = self.lock().messages.pop_front();
    head.map(|message| match Arc::try_unwrap(message) {
      | Ok(owned) => owned.into_inner(),
      | Err(shared) => shared.lock().clone(),
    })
  }

  fn snapshot(&self) -> Vec<Arc<Mutex<T>>> {
    self.lock().messages.iter().cloned().collect()
  }

  /// Clones each message the buffer holds now, after its lock is released.
  fn copies(&self) -> Vec<T>
  where
    T: Clone,
  {
    self.snapshot().iter().map(|message| message.lock().clone()).collect()
  }

  fn lock(&self) -> MutexGuard<'_, StashState<T>> {
    self.state.lock()
  }
}

impl<T: 'static> Clone for StashBuffer<T> {
  fn clone(&self) -> Self {
    Self { state: self.state.clone() }
  }
}

impl<T: 'static> fmt::Debug for StashBuffer<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let state = self.lock();
    write!(formatter, "StashBuffer({}/{})", state.messages.len(), state.capacity)
  }
}

/// Forgets the behavior of the unstash in progress when the outermost unstash
/// returns, as Pekko's `finally` does.
struct UnstashProgress<'a, T: 'static> {
  buffer: &'a StashBuffer<T>,
  outermost: bool,
}

impl<'a, T: 'static> UnstashProgress<'a, T> {
  fn enter(buffer: &'a StashBuffer<T>) -> Self {
    let outermost = buffer.lock().unstashing.is_none();
    Self { buffer, outermost }
  }
}

impl<T: 'static> Drop for UnstashProgress<'_, T> {
  fn drop(&mut self) {
    if self.outermost {
      let forgotten = self.buffer.lock().unstashing.take();
      drop(forgotten);
    }
  }
}
