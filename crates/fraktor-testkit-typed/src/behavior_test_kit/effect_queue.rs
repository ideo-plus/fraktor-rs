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
  mem,
  sync::{Arc, Mutex, PoisonError},
};

use crate::behavior_test_kit::effect::Effect;

/// Records an effect into the queue a queue forwards to.
type Forward<T> = Arc<dyn Fn(Effect<T>) + Send + Sync>;

/// The recorded effects and optional forwarding target, guarded by one lock so
/// concurrent `push` and `forward_into` cannot strand an effect in the old
/// queue.
type QueueState<T> = (VecDeque<Effect<T>>, Option<Forward<T>>);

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
    Self { state: Arc::new(Mutex::new((VecDeque::new(), None))) }
  }

  /// Records `effect`, after the ones recorded before it.
  pub(crate) fn push(&self, effect: Effect<T>) {
    let pending = {
      let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
      match &state.1 {
        | Some(forward) => Some((Arc::clone(forward), effect)),
        | None => {
          state.0.push_back(effect);
          None
        },
      }
    };
    if let Some((forward, effect)) = pending {
      forward(effect);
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
    let forward_target = target.clone();
    let forward_map = map.clone();
    let forward: Forward<T> =
      Arc::new(move |effect: Effect<T>| forward_target.push(effect.map_message(forward_map.clone())));
    let (recorded, previous) = {
      let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
      (mem::take(&mut state.0), state.1.replace(forward))
    };
    drop(previous);
    for effect in recorded {
      target.push(effect.map_message(map.clone()));
    }
  }
}

impl<T: 'static> Clone for EffectQueue<T> {
  fn clone(&self) -> Self {
    Self { state: Arc::clone(&self.state) }
  }
}
