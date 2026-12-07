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

//! Contract tests for `Behaviors::with_timers`, `TimerScheduler`, and
//! `ActorContext::schedule_once` in `BehaviorTestKit` (#1335).

use std::time::Duration;

use fraktor_actor_typed::{
  behavior::Behaviors,
  timer::{TimerKey, TimerMode},
};
use fraktor_testkit_typed::behavior_test_kit::{BehaviorTestKit, Effect};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Msg {
  StartSingle(&'static str),
  StartFixedDelay(&'static str),
  Cancel(&'static str),
  CancelAll,
  Tick(&'static str),
}

#[test]
fn rescheduling_same_key_sets_overriding_and_cancelling_inactive_is_noop() {
  let behavior = Behaviors::with_timers(|timers| {
    Behaviors::receive(move |_, msg: Msg| {
      match msg {
        | Msg::StartSingle(k) => timers.start_single_timer(k, Msg::Tick(k), Duration::from_secs(1)),
        | Msg::StartFixedDelay(k) => timers.start_timer_with_fixed_delay(k, Msg::Tick(k), Duration::from_secs(2)),
        | Msg::Cancel(k) => timers.cancel(k),
        | Msg::CancelAll => timers.cancel_all(),
        | Msg::Tick(_) => {},
      }
      Behaviors::same()
    })
  });

  let mut testkit = BehaviorTestKit::new(behavior);
  testkit.expect_effect(&Effect::NoEffects);

  // Cancelling an inactive timer produces no effect.
  testkit.run(Msg::Cancel("missing"));
  testkit.expect_effect(&Effect::NoEffects);

  // First schedule: overriding = false.
  testkit.run(Msg::StartSingle("k1"));
  let first = testkit.expect_effect_matching(|e| match e {
    | Effect::TimerScheduled(s) => Some(s.clone()),
    | _ => None,
  });
  assert!(!first.overriding());
  assert_eq!(first.mode(), TimerMode::SingleMode);

  // Second schedule with same key: overriding = true.
  testkit.run(Msg::StartFixedDelay("k1"));
  let second = testkit.expect_effect_matching(|e| match e {
    | Effect::TimerScheduled(s) => Some(s.clone()),
    | _ => None,
  });
  assert!(second.overriding());
  assert_eq!(second.mode(), TimerMode::FixedDelayMode);

  // Cancel all cancels k1 and prevents send() from delivering.
  testkit.run(Msg::CancelAll);
  testkit.expect_effect(&Effect::TimerCancelled(TimerKey::from("k1")));
  second.send();
  assert!(!testkit.self_inbox().has_messages());
}

#[test]
fn timer_key_distinguishes_concrete_types() {
  assert_eq!(TimerKey::new(1u32), TimerKey::new(1u32));
  assert_ne!(TimerKey::new(1u32), TimerKey::new(1u64));
  assert_eq!(TimerKey::from("abc"), TimerKey::new("abc".to_owned()));
}
