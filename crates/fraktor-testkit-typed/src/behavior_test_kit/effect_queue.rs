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

/// The effects an actor recorded, oldest first.
///
/// Mirrors the `effectQueue` of Pekko's `EffectfulActorContext`. A timer
/// scheduler keeps a handle to the queue of the actor it was made for, and
/// records into it after the context that made it is gone, so the queue of a
/// child that started with its message type erased forwards to the queue of
/// the child's test kit once the test names the type
/// ([`Self::forward_into`]).
pub(crate) struct EffectQueue<T: 'static> {
  effects: Arc<Mutex<VecDeque<Effect<T>>>>,
  forward: Arc<Mutex<Option<Forward<T>>>>,
}

impl<T: 'static> EffectQueue<T> {
  /// Creates an empty queue.
  pub(crate) fn new() -> Self {
    Self { effects: Arc::new(Mutex::new(VecDeque::new())), forward: Arc::new(Mutex::new(None)) }
  }

  /// Records `effect`, after the ones recorded before it.
  pub(crate) fn push(&self, effect: Effect<T>) {
    let forward = self.forward.lock().unwrap_or_else(PoisonError::into_inner).clone();
    match forward {
      | Some(forward) => forward(effect),
      | None => self.effects.lock().unwrap_or_else(PoisonError::into_inner).push_back(effect),
    }
  }

  /// Takes the oldest recorded effect out of the queue.
  pub(crate) fn poll(&self) -> Option<Effect<T>> {
    self.effects.lock().unwrap_or_else(PoisonError::into_inner).pop_front()
  }

  /// Returns whether no effect is recorded.
  pub(crate) fn is_empty(&self) -> bool {
    self.effects.lock().unwrap_or_else(PoisonError::into_inner).is_empty()
  }

  /// Moves the recorded effects into `target`, their messages mapped by
  /// `map`, and makes every later record of this queue go to `target` the
  /// same way.
  pub(crate) fn forward_into<U: Send + 'static>(
    &self,
    target: EffectQueue<U>,
    map: impl Fn(T) -> U + Clone + Send + Sync + 'static,
  ) {
    let recorded = mem::take(&mut *self.effects.lock().unwrap_or_else(PoisonError::into_inner));
    for effect in recorded {
      target.push(effect.map_message(map.clone()));
    }
    let forward: Forward<T> = Arc::new(move |effect: Effect<T>| target.push(effect.map_message(map.clone())));
    let previous = self.forward.lock().unwrap_or_else(PoisonError::into_inner).replace(forward);
    drop(previous);
  }
}

impl<T: 'static> Clone for EffectQueue<T> {
  fn clone(&self) -> Self {
    Self { effects: Arc::clone(&self.effects), forward: Arc::clone(&self.forward) }
  }
}
