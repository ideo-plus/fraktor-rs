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

//! `TimerSchedulerImpl` for `StubbedActorContext` / `BehaviorTestKit`.

use std::{
  collections::VecDeque,
  mem,
  sync::{Arc, Mutex, PoisonError},
  time::Duration,
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  timer::{TimerKey, TimerMode, TimerSchedulerImpl},
};

use crate::behavior_test_kit::{effect::Effect, timer_scheduled::TimerScheduled};

type ActiveTimerEntry<T> = (TimerKey, Arc<T>, TimerMode);
/// The active timers of one actor in the order they were started; a restart of
/// a key keeps its place, as Pekko's `activeTimers` map does for the few keys
/// an actor holds (`EffectfulActorContext.scala:164`).
pub(crate) type ActiveTimers<T> = Arc<Mutex<Vec<ActiveTimerEntry<T>>>>;

/// Records `TimerScheduled` and `TimerCancelled` effects into the owning
/// `StubbedActorContext`'s shared effect queue.
///
/// Mirrors `EffectfulActorContext.mkTimer` (`EffectfulActorContext.scala:163-209`).
pub(crate) struct StubbedTimerScheduler<T: 'static> {
  self_ref: ActorRef<T>,
  effects: Arc<Mutex<VecDeque<Effect<T>>>>,
  active_timers: ActiveTimers<T>,
}

impl<T: Clone + Send + Sync + 'static> StubbedTimerScheduler<T> {
  /// Creates a stubbed timer scheduler bound to `self_ref` and `effects`,
  /// over the actor's `active_timers`, which every scheduler of the actor
  /// shares.
  pub(crate) fn new(
    self_ref: ActorRef<T>,
    effects: Arc<Mutex<VecDeque<Effect<T>>>>,
    active_timers: ActiveTimers<T>,
  ) -> Self {
    Self { self_ref, effects, active_timers }
  }

  fn start_timer(&self, key: TimerKey, msg: T, delay: Duration, mode: TimerMode) {
    let msg_arc = Arc::new(msg);
    let send_key = key.clone();
    let active_timers = Arc::clone(&self.active_timers);
    let self_ref = self.self_ref.clone();
    let send_action: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
      let (to_send, removed) = {
        let mut guard = active_timers.lock().unwrap_or_else(PoisonError::into_inner);
        match guard.iter().position(|(key, ..)| *key == send_key) {
          | Some(index) if guard[index].2 == TimerMode::SingleMode => {
            let removed = guard.remove(index);
            (Some(Arc::clone(&removed.1)), Some(removed))
          },
          | Some(index) => (Some(Arc::clone(&guard[index].1)), None),
          | None => (None, None),
        }
      };
      drop(removed);
      if let Some(entry_msg) = to_send {
        self_ref.tell((*entry_msg).clone());
      }
    });

    let (overriding, previous) = {
      let mut guard = self.active_timers.lock().unwrap_or_else(PoisonError::into_inner);
      let entry = (key.clone(), Arc::clone(&msg_arc), mode);
      let previous = match guard.iter().position(|(active, ..)| *active == key) {
        | Some(index) => Some(mem::replace(&mut guard[index], entry)),
        | None => {
          guard.push(entry);
          None
        },
      };
      (previous.is_some(), previous)
    };
    drop(previous);

    let effect =
      Effect::TimerScheduled(TimerScheduled::new(key, (*msg_arc).clone(), delay, mode, overriding, send_action));
    let mut effects = self.effects.lock().unwrap_or_else(PoisonError::into_inner);
    effects.push_back(effect);
  }
}

impl<T: Clone + Send + Sync + 'static> TimerSchedulerImpl<T> for StubbedTimerScheduler<T> {
  fn start_single_timer(&self, key: TimerKey, msg: T, delay: Duration) {
    self.start_timer(key, msg, delay, TimerMode::SingleMode);
  }

  fn start_timer_with_fixed_delay(&self, key: TimerKey, msg: T, delay: Duration) {
    self.start_timer(key, msg, delay, TimerMode::FixedDelayMode);
  }

  fn start_timer_with_fixed_delay_with_initial(&self, key: TimerKey, msg: T, initial_delay: Duration, delay: Duration) {
    self.start_timer(key, msg, delay, TimerMode::FixedDelayModeWithInitialDelay(initial_delay));
  }

  fn start_timer_at_fixed_rate(&self, key: TimerKey, msg: T, interval: Duration) {
    self.start_timer(key, msg, interval, TimerMode::FixedRateMode);
  }

  fn start_timer_at_fixed_rate_with_initial(&self, key: TimerKey, msg: T, initial_delay: Duration, interval: Duration) {
    self.start_timer(key, msg, interval, TimerMode::FixedRateModeWithInitialDelay(initial_delay));
  }

  fn is_timer_active(&self, key: &TimerKey) -> bool {
    let guard = self.active_timers.lock().unwrap_or_else(PoisonError::into_inner);
    guard.iter().any(|(active, ..)| active == key)
  }

  fn cancel(&self, key: &TimerKey) {
    let removed = {
      let mut guard = self.active_timers.lock().unwrap_or_else(PoisonError::into_inner);
      guard.iter().position(|(active, ..)| active == key).map(|index| guard.remove(index))
    };
    if removed.is_some() {
      let effect = Effect::TimerCancelled(key.clone());
      let mut effects = self.effects.lock().unwrap_or_else(PoisonError::into_inner);
      effects.push_back(effect);
    }
    drop(removed);
  }

  fn cancel_all(&self) {
    let drained = {
      let mut guard = self.active_timers.lock().unwrap_or_else(PoisonError::into_inner);
      mem::take(&mut *guard)
    };
    // Records the cancellations in the order the timers started, then drops
    // the messages after the lock is released.
    {
      let mut effects = self.effects.lock().unwrap_or_else(PoisonError::into_inner);
      for (key, ..) in &drained {
        effects.push_back(Effect::TimerCancelled(key.clone()));
      }
    }
    drop(drained);
  }
}
