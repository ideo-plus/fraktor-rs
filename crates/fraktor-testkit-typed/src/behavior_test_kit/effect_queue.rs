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
  sync::{Arc, Condvar, Mutex, PoisonError},
};

use crate::behavior_test_kit::effect::Effect;

/// Records an effect into the queue a queue forwards to.
type Forward<T> = Arc<dyn Fn(Effect<T>) + Send + Sync>;

/// The buffered `(sequence, effect)` entries, optional forwarding target,
/// whether a drainer is active, the next sequence number to assign, and the
/// count of forwarded entries whose forwarding has completed.
///
/// Guarded by one lock paired with a condition variable so concurrent `push`
/// and `forward_into` preserve FIFO order, lose no effects, and never return
/// from a forwarded `push` before its effect is recorded in the target queue.
type QueueState<T> = (VecDeque<(u64, Effect<T>)>, Option<Forward<T>>, bool, u64, u64);

/// The effects an actor recorded, oldest first.
///
/// Mirrors the `effectQueue` of Pekko's `EffectfulActorContext`. A timer
/// scheduler keeps a handle to the queue of the actor it was made for, and
/// records into it after the context that made it is gone, so the queue of a
/// child that started with its message type erased forwards to the queue of
/// the child's test kit once the test names the type
/// ([`Self::forward_into`]).
pub(crate) struct EffectQueue<T: 'static> {
  shared: Arc<(Mutex<QueueState<T>>, Condvar)>,
}

impl<T: 'static> EffectQueue<T> {
  /// Creates an empty queue.
  pub(crate) fn new() -> Self {
    Self { shared: Arc::new((Mutex::new((VecDeque::new(), None, false, 0, 0)), Condvar::new())) }
  }

  /// Records `effect`, after the ones recorded before it.
  ///
  /// When this queue forwards to another queue, this call does not return until
  /// `effect` (and every earlier buffered effect) has been recorded in the
  /// target queue, so a later direct push on the target queue cannot overtake
  /// a completed push here.
  pub(crate) fn push(&self, effect: Effect<T>) {
    let target_seq = {
      let mut state = self.shared.0.lock().unwrap_or_else(PoisonError::into_inner);
      let (effects, forward, draining, next_seq, _) = &mut *state;
      let seq = *next_seq;
      *next_seq += 1;
      effects.push_back((seq, effect));
      if forward.is_none() {
        return;
      }
      if !*draining {
        *draining = true;
        None
      } else {
        Some(seq)
      }
    };
    match target_seq {
      | None => self.drain_forwarded(),
      | Some(seq) => self.wait_until_forwarded(seq),
    }
  }

  /// Takes the oldest recorded effect out of the queue.
  pub(crate) fn poll(&self) -> Option<Effect<T>> {
    self.shared.0.lock().unwrap_or_else(PoisonError::into_inner).0.pop_front().map(|(_, effect)| effect)
  }

  /// Returns whether no effect is recorded.
  pub(crate) fn is_empty(&self) -> bool {
    self.shared.0.lock().unwrap_or_else(PoisonError::into_inner).0.is_empty()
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
    let (previous, action) = {
      let mut state = self.shared.0.lock().unwrap_or_else(PoisonError::into_inner);
      let (effects, forward_slot, draining, _, _) = &mut *state;
      let previous = forward_slot.replace(forward);
      let action = if effects.is_empty() {
        None
      } else if !*draining {
        *draining = true;
        Some(None)
      } else {
        effects.back().map(|(seq, _)| Some(*seq))
      };
      (previous, action)
    };
    drop(previous);
    match action {
      | Some(None) => self.drain_forwarded(),
      | Some(Some(seq)) => self.wait_until_forwarded(seq),
      | None => {},
    }
  }

  fn wait_until_forwarded(&self, seq: u64) {
    let should_drain = {
      let mut state = self.shared.0.lock().unwrap_or_else(PoisonError::into_inner);
      loop {
        if state.4 > seq {
          break false;
        }
        if !state.2 {
          let (_, _, draining, _, _) = &mut *state;
          *draining = true;
          break true;
        }
        state = self.shared.1.wait(state).unwrap_or_else(PoisonError::into_inner);
      }
    };
    if should_drain {
      self.drain_forwarded();
    }
  }

  fn drain_forwarded(&self) {
    loop {
      let next = {
        let mut state = self.shared.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (effects, forward, draining, _, _) = &mut *state;
        match forward {
          | Some(forward) => match effects.pop_front() {
            | Some((seq, effect)) => Some((Arc::clone(forward), seq, effect)),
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
      let Some((forward, seq, effect)) = next else {
        self.shared.1.notify_all();
        break;
      };
      match catch_unwind(AssertUnwindSafe(|| forward(effect))) {
        | Ok(()) => {
          {
            let mut state = self.shared.0.lock().unwrap_or_else(PoisonError::into_inner);
            let (_, _, _, _, drained_seq) = &mut *state;
            *drained_seq = seq + 1;
          }
          self.shared.1.notify_all();
        },
        | Err(payload) => {
          {
            let mut state = self.shared.0.lock().unwrap_or_else(PoisonError::into_inner);
            let (_, _, draining, _, drained_seq) = &mut *state;
            *drained_seq = seq + 1;
            *draining = false;
          }
          self.shared.1.notify_all();
          resume_unwind(payload);
        },
      }
    }
  }
}

impl<T: 'static> Clone for EffectQueue<T> {
  fn clone(&self) -> Self {
    Self { shared: Arc::clone(&self.shared) }
  }
}
