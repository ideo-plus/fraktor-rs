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

// RED tests for #1209 (docs/pekko-differences.md row 186):
// Pekko v2.0.0 `FSM.scala:553` (`startTimerWithFixedDelay`), `:593`
// (`startSingleTimer`), `:611` (`cancelTimer`), and `:690-701` (`initialize`)
// allow starting and cancelling named timers directly on `Fsm` outside state
// functions and transition handlers (e.g. in the actor constructor before
// `initialize()`, or even without calling `initialize()`).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::actor_system::ActorSystem,
  actor::{Fsm, FsmState, Props},
  message::Message,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum State {
  Idle,
}

#[test]
fn fsm_must_allow_starting_and_cancelling_named_timers_in_constructor_before_initialize() {
  let received = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let received_in_actor = Arc::clone(&received);

  let mut system = ActorSystem::new("FsmConstructorTimers", Arc::new(ChannelBoundary::new()));
  let props = Props::new(move || {
    let received = Arc::clone(&received_in_actor);
    let mut fsm = Fsm::new();
    fsm.start_with(State::Idle, ());
    fsm.when(State::Idle, move |_ctx, _view, message, ()| {
      if let Some(&text) = message.downcast_ref::<&'static str>() {
        received.lock().unwrap().push(text);
        return Some(FsmState::stay());
      }
      None
    });
    fsm.start_single_timer("T", Message::new("fired"), Duration::from_millis(20));
    fsm.start_timer_with_fixed_delay("C", Message::new("cancelled"), Duration::from_millis(20));
    fsm.cancel_timer("C");
    assert!(fsm.is_timer_active("T"));
    assert!(!fsm.is_timer_active("C"));
    fsm.initialize();
    fsm
  });

  let _actor = system.actor_of(props);
  let deadline = std::time::Instant::now() + Duration::from_secs(2);
  while std::time::Instant::now() < deadline {
    system.run_until_idle();
    if !received.lock().unwrap().is_empty() {
      break;
    }
    system.await_envelope(Duration::from_millis(10));
  }

  assert_eq!(*received.lock().unwrap(), vec!["fired"]);
  let terminated = system.terminate();
  drop(terminated);
}

#[test]
fn fsm_must_allow_starting_named_timer_in_constructor_without_calling_initialize() {
  let received = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let received_in_actor = Arc::clone(&received);

  let mut system = ActorSystem::new("FsmConstructorTimerNoInit", Arc::new(ChannelBoundary::new()));
  let props = Props::new(move || {
    let received = Arc::clone(&received_in_actor);
    let mut fsm = Fsm::new();
    fsm.start_with(State::Idle, ());
    fsm.when(State::Idle, move |_ctx, _view, message, ()| {
      if let Some(&text) = message.downcast_ref::<&'static str>() {
        received.lock().unwrap().push(text);
        return Some(FsmState::stay());
      }
      None
    });
    fsm.start_single_timer("T", Message::new("no-init"), Duration::from_millis(20));
    assert!(fsm.is_timer_active("T"));
    fsm
  });

  let _actor = system.actor_of(props);
  let deadline = std::time::Instant::now() + Duration::from_secs(2);
  while std::time::Instant::now() < deadline {
    system.run_until_idle();
    if !received.lock().unwrap().is_empty() {
      break;
    }
    system.await_envelope(Duration::from_millis(10));
  }

  assert_eq!(*received.lock().unwrap(), vec!["no-init"]);
  let terminated = system.terminate();
  drop(terminated);
}
