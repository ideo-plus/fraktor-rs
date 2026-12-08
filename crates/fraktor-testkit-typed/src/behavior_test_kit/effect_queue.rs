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

//! The record of the effects of one actor, which every recorder of the actor
//! shares.

use std::{
  collections::VecDeque,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::{Arc, Mutex, PoisonError},
};

use crate::behavior_test_kit::effect::Effect;

/// Records an effect into the queue a queue forwards to.
type Forward<T> = Arc<dyn Fn(Effect<T>) + Send + Sync>;

/// The buffered effects, optional forwarding target, and whether a drainer is
/// currently forwarding buffered effects in FIFO order. Guarded by one lock so
/// concurrent `push` and `forward_into` neither lose nor reorder effects.
type QueueState<T> = (VecDeque<Effect<T>>, Option<Forward<T>>, bool);

/// The effects an actor recorded, oldest first.
///
/// Mirrors the `effectQueue` of Pekko's `EffectfulActorContext`. A timer
/// scheduler keeps a handle to the queue of the actor it was made for, and
/// records into it after the context that made it is gone, so the queue of a
/// child that started with its message type erased forwards to the queue of
/// the child's test kit once the test names the type
/// ([`Self::forward_into`]).
pub(crate) struct EffectQueue<T: 'static> {
  state: Arc<Mutex<QueueState<T>>>,
}

impl<T: 'static> EffectQueue<T> {
  /// Creates an empty queue.
  pub(crate) fn new() -> Self {
    Self { state: Arc::new(Mutex::new((VecDeque::new(), None, false))) }
  }

  /// Records `effect`, after the ones recorded before it.
  pub(crate) fn push(&self, effect: Effect<T>) {
    let should_drain = {
      let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
      let (effects, forward, draining) = &mut *state;
      effects.push_back(effect);
      if forward.is_some() && !*draining {
        *draining = true;
        true
      } else {
        false
      }
    };
    if should_drain {
      self.drain_forwarded();
    }
  }

  /// Takes the oldest recorded effect out of the queue.
  pub(crate) fn poll(&self) -> Option<Effect<T>> {
    self.state.lock().unwrap_or_else(PoisonError::into_inner).0.pop_front()
  }

  /// Returns whether no effect is recorded.
  pub(crate) fn is_empty(&self) -> bool {
    self.state.lock().unwrap_or_else(PoisonError::into_inner).0.is_empty()
  }

  /// Moves the recorded effects into `target`, their messages mapped by
  /// `map`, and makes every later record of this queue go to `target` the
  /// same way.
  pub(crate) fn forward_into<U: Send + 'static>(
    &self,
    target: EffectQueue<U>,
    map: impl Fn(T) -> U + Clone + Send + Sync + 'static,
  ) {
    let forward: Forward<T> = Arc::new(move |effect: Effect<T>| target.push(effect.map_message(map.clone())));
    let (previous, should_drain) = {
      let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
      let (effects, forward_slot, draining) = &mut *state;
      let previous = forward_slot.replace(forward);
      let should_drain = if !*draining && !effects.is_empty() {
        *draining = true;
        true
      } else {
        false
      };
      (previous, should_drain)
    };
    drop(previous);
    if should_drain {
      self.drain_forwarded();
    }
  }

  fn drain_forwarded(&self) {
    loop {
      let next = {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let (effects, forward, draining) = &mut *state;
        match forward {
          | Some(forward) => match effects.pop_front() {
            | Some(effect) => Some((Arc::clone(forward), effect)),
            | None => {
              *draining = false;
              None
            },
          },
          | None => {
            *draining = false;
            None
          },
        }
      };
      let Some((forward, effect)) = next else {
        break;
      };
      if let Err(payload) = catch_unwind(AssertUnwindSafe(|| forward(effect))) {
        {
          let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
          let (_, _, draining) = &mut *state;
          *draining = false;
        }
        resume_unwind(payload);
      }
    }
  }
}

impl<T: 'static> Clone for EffectQueue<T> {
  fn clone(&self) -> Self {
    Self { state: Arc::clone(&self.state) }
  }
}
