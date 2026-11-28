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

//! Unit tests for [`Fsm`](super::Fsm) that read the machine's own record
//! through an [`FsmHandle`] the test attaches itself.
//!
//! #361: stopping the machine does not touch the state timer slot. Pekko's
//! `postStop` runs `terminate`, which cancels `timeoutFuture` without setting
//! it back to `None` (`FSM.scala:927-939`), so `isStateTimerActive`
//! (`FSM.scala:636`) stays true inside the stopped machine. `TestFSMRef`
//! cannot read it after the stop (every accessor throws), so these tests
//! read the handle directly (docs/design/issue-198-fsm-timing-actor-ref.md,
//! section 11.4).

use alloc::string::String;
use alloc::string::ToString;
use core::time::Duration;

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use crate::adaptor::ChannelBoundary;
use crate::adaptor::UnwindCatcher;
use crate::kernel::actor::test_support::FsmHandle;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Fsm;
use crate::kernel::actor::FsmState;
use crate::kernel::actor::FsmTimeout;
use crate::kernel::actor::FsmView;
use crate::kernel::actor::Props;
use crate::kernel::actor::StateTimeout;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::Clock;

struct ManualClock(AtomicU64);

impl ManualClock {
  fn new() -> Self {
    Self(AtomicU64::new(Duration::from_secs(1).as_nanos() as u64))
  }

  fn advance(&self, by: Duration) {
    self.0.fetch_add(by.as_nanos() as u64, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// Runs `machine`, with `handle` attached, in a system on a manual clock.
fn start(
  name: &str,
  handle: &FsmHandle<u8, String>,
  machine: fn() -> Fsm<u8, String>,
) -> (ActorSystem, Arc<ManualClock>, ActorRef) {
  let mut system = ActorSystem::with_failure_catcher(name, Arc::new(ChannelBoundary::new()), Arc::new(UnwindCatcher));
  let clock = Arc::new(ManualClock::new());
  system.set_clock(clock.clone());
  let attached = handle.clone();
  let actor = system.actor_of(Props::new(move || {
    let mut fsm = machine();
    fsm.attach_handle(attached.clone());
    fsm
  }));
  system.run_until_idle();
  (system, clock, actor)
}

/// State 1 arms its own timeout of 60 s and stays on every event.
fn armed_machine() -> Fsm<u8, String> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, String::new());
  fsm.when_with_state_timeout(
    1,
    Some(Duration::from_secs(60)),
    |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &String| Some(FsmState::stay()),
  );
  fsm.initialize();
  fsm
}

/// State 1 has no timeout and goes to state 2 for 100 ms on `arm`. State
/// 2 has no timeout of its own and stays on everything, the state timeout
/// included, so the slot the timeout left behind is not armed again.
fn timed_out_machine() -> Fsm<u8, String> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, String::new());
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &String| {
    if event.downcast_ref::<&'static str>() == Some(&"arm") {
      return Some(FsmState::goto(2).for_max(FsmTimeout::After(Duration::from_millis(100))));
    }
    Some(FsmState::stay())
  });
  fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &String| {
    if event.is::<StateTimeout>() {
      return Some(FsmState::stay().using("timed-out".to_string()));
    }
    Some(FsmState::stay())
  });
  fsm.initialize();
  fsm
}

#[test]
fn stopping_a_machine_with_its_state_timer_armed_keeps_the_slot() {
  let handle = FsmHandle::new();
  let (mut system, _clock, actor) = start("FsmStopKeepsSlot", &handle, armed_machine);
  assert!(handle.is_state_timer_active(), "the initial state did not arm its timeout");

  system.stop(&actor);
  system.run_until_idle();

  assert!(system.is_actor_terminated(&actor), "the machine did not stop");
  assert!(handle.is_state_timer_active(), "the stop cleared the state timer slot");
}

// The shape of the Quint run `stopKeepsStateTimerSlotTest`: the state
// timeout is received, which leaves the slot set until the next ordinary
// message, and the machine is stopped in a state that arms nothing.
#[test]
fn stopping_a_machine_after_its_state_timeout_keeps_the_slot() {
  let handle = FsmHandle::new();
  let (mut system, clock, actor) = start("FsmStopAfterTimeoutKeepsSlot", &handle, timed_out_machine);
  actor.tell("arm", system.dead_letters());
  system.run_until_idle();
  clock.advance(Duration::from_millis(100));
  system.run_until_idle();
  assert_eq!(handle.state_data().as_deref(), Some("timed-out"), "the state timeout was not received");
  assert!(handle.is_state_timer_active(), "receiving the state timeout cleared the slot");

  system.stop(&actor);
  system.run_until_idle();

  assert!(system.is_actor_terminated(&actor), "the machine did not stop");
  assert!(handle.is_state_timer_active(), "the stop cleared the state timer slot");
}
