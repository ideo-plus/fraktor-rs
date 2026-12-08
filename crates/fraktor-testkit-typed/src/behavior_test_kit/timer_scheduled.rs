// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The effect of starting a timer through `TimerScheduler`.

use std::{fmt, sync::Arc, time::Duration};

use fraktor_actor_typed::timer::{TimerKey, TimerMode};

/// A timer scheduled through `Behaviors::with_timers`.
///
/// Mirrors `Effect.TimerScheduled`. Equality compares `(key, msg, delay, mode,
/// overriding)` and ignores the `send` callback, as in Pekko.
pub struct TimerScheduled<T: 'static> {
  key: TimerKey,
  msg: T,
  delay: Duration,
  mode: TimerMode,
  overriding: bool,
  send: Arc<dyn Fn() + Send + Sync>,
}

impl<T: 'static> TimerScheduled<T> {
  /// Creates a recorded `TimerScheduled` effect.
  pub(crate) fn new(
    key: TimerKey,
    msg: T,
    delay: Duration,
    mode: TimerMode,
    overriding: bool,
    send: Arc<dyn Fn() + Send + Sync>,
  ) -> Self {
    Self { key, msg, delay, mode, overriding, send }
  }

  /// Transforms the scheduled message type from `T` to `U`.
  pub(crate) fn map_message<U: 'static>(self, map: impl FnOnce(T) -> U) -> TimerScheduled<U> {
    TimerScheduled {
      key: self.key,
      msg: map(self.msg),
      delay: self.delay,
      mode: self.mode,
      overriding: self.overriding,
      send: self.send,
    }
  }

  /// Returns the timer key.
  pub fn key(&self) -> &TimerKey {
    &self.key
  }

  /// Returns the scheduled message.
  pub fn msg(&self) -> &T {
    &self.msg
  }

  /// Returns the timer delay or interval.
  pub fn delay(&self) -> Duration {
    self.delay
  }

  /// Returns the scheduling mode of this timer.
  pub fn mode(&self) -> TimerMode {
    self.mode
  }

  /// Returns whether this timer replaced an existing active timer with the
  /// same key.
  pub fn overriding(&self) -> bool {
    self.overriding
  }

  /// Fires this timer, delivering its message to the owning actor's inbox if
  /// the timer is still active.
  ///
  /// Mirrors `Effect.TimerScheduled.send()`.
  pub fn send(&self) {
    (self.send)();
  }
}

impl<T: Clone + 'static> Clone for TimerScheduled<T> {
  fn clone(&self) -> Self {
    Self {
      key: self.key.clone(),
      msg: self.msg.clone(),
      delay: self.delay,
      mode: self.mode,
      overriding: self.overriding,
      send: Arc::clone(&self.send),
    }
  }
}

impl<T: PartialEq + 'static> PartialEq for TimerScheduled<T> {
  fn eq(&self, other: &Self) -> bool {
    self.key == other.key
      && self.msg == other.msg
      && self.delay == other.delay
      && self.mode == other.mode
      && self.overriding == other.overriding
  }
}

impl<T: Eq + 'static> Eq for TimerScheduled<T> {}

impl<T: fmt::Debug + 'static> fmt::Debug for TimerScheduled<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("TimerScheduled")
      .field("key", &self.key)
      .field("msg", &self.msg)
      .field("delay", &self.delay)
      .field("mode", &self.mode)
      .field("overriding", &self.overriding)
      .finish()
  }
}
