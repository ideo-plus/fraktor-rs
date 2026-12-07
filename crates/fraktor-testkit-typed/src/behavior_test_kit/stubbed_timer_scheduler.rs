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
  collections::{HashMap, VecDeque},
  mem,
  sync::{Arc, Mutex, PoisonError},
  time::Duration,
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  timer::{TimerKey, TimerMode, TimerSchedulerImpl},
};

use crate::behavior_test_kit::{effect::Effect, timer_scheduled::TimerScheduled};

type ActiveTimerEntry<T> = (Arc<T>, TimerMode);
type ActiveTimers<T> = Arc<Mutex<HashMap<TimerKey, ActiveTimerEntry<T>>>>;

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
  /// Creates a new stubbed timer scheduler bound to `self_ref` and `effects`.
  pub(crate) fn new(self_ref: ActorRef<T>, effects: Arc<Mutex<VecDeque<Effect<T>>>>) -> Self {
    Self { self_ref, effects, active_timers: Arc::new(Mutex::new(HashMap::new())) }
  }

  fn start_timer(&self, key: TimerKey, msg: T, delay: Duration, mode: TimerMode) {
    let msg_arc = Arc::new(msg);
    let send_key = key.clone();
    let active_timers = Arc::clone(&self.active_timers);
    let self_ref = self.self_ref.clone();
    let send_action: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
      let (to_send, removed) = {
        let mut guard = active_timers.lock().unwrap_or_else(PoisonError::into_inner);
        match guard.get(&send_key) {
          | Some((entry_msg, TimerMode::SingleMode)) => {
            let entry_msg = Arc::clone(entry_msg);
            let removed = guard.remove(&send_key);
            (Some(entry_msg), removed)
          },
          | Some((entry_msg, _)) => (Some(Arc::clone(entry_msg)), None),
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
      let previous = guard.insert(key.clone(), (Arc::clone(&msg_arc), mode));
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
    guard.contains_key(key)
  }

  fn cancel(&self, key: &TimerKey) {
    let removed = {
      let mut guard = self.active_timers.lock().unwrap_or_else(PoisonError::into_inner);
      guard.remove(key)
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
    for (key, value) in drained {
      let effect = Effect::TimerCancelled(key);
      let mut effects = self.effects.lock().unwrap_or_else(PoisonError::into_inner);
      effects.push_back(effect);
      drop(value);
    }
  }
}
