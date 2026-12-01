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

//! Tests of the test handle itself: the timer driver ends when the
//! machine it watches stops for good, not only when the handle is
//! dropped.

use core::time::Duration;

use std::cell::Cell;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::kernel::actor::{ActorContext, Fsm, FsmState, FsmView};
use fraktor_actor::kernel::actor_system::ActorSystem;
use fraktor_actor::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::setup::ActorSystemSetup;

use crate::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;

use super::{fsm_timer_too_far_message, TestFsmRef, FSM_TIMER_MAX_DELAY};

fn system_with_calling_thread(name: &str) -> ActorSystem {
  let setup = ActorSystemSetup::empty().and(Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_string(),
    kind: DispatcherKind::CallingThread,
  }]));
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn timer_fsm() -> Fsm<i32, ()> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, ());
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _data: &()| {
    Some(FsmState::stay())
  });
  fsm.when_with_state_timeout(2, Some(FSM_TIMER_MAX_DELAY + Duration::from_nanos(1)), |_, _, _, _| {
    Some(FsmState::stay())
  });
  fsm
}

#[test]
fn the_timer_driver_ends_when_the_machine_stops_for_good() {
  let mut system = system_with_calling_thread("TestFsmRefDriverStop");
  let fsm = TestFsmRef::new(&mut system, timer_fsm);
  let target = fsm.actor_ref();
  system.stop(&target);
  let deadline = std::time::Instant::now() + Duration::from_secs(3);
  while !fsm.stop_driver.load(Ordering::Relaxed) {
    assert!(std::time::Instant::now() < deadline, "the timer driver kept running after the machine stopped for good");
    system.downgrade().run_until_idle();
    std::thread::sleep(Duration::from_millis(5));
  }
  system.terminate();
}

const WAIT: Duration = Duration::from_secs(5);

thread_local! {
  static RESULT_LATCH: Cell<Option<(Sender<()>, Receiver<()>)>> = const { Cell::new(None) };
}

impl<S, D> TestFsmRef<S, D> {
  pub(super) fn before_set_state_result() {
    if let Some((arrived, resume)) = RESULT_LATCH.take() {
      arrived.send(()).unwrap();
      resume.recv_timeout(WAIT).expect("caller was not released to read its result");
    }
  }
}

fn interleaved_results(
  initial: i32,
  first: (Option<i32>, Option<Duration>),
  second: (Option<i32>, Option<Duration>),
) -> [Result<(), String>; 2] {
  let mut system = system_with_calling_thread("SetStateResults");
  let fsm = TestFsmRef::new(&mut system, move || {
    let mut machine = timer_fsm();
    machine.start_with(initial, ());
    machine
  });
  let call = |(target, delay), arrived, resume| {
    RESULT_LATCH.set(Some((arrived, resume)));
    catch_unwind(AssertUnwindSafe(|| fsm.set_state(target, None, delay)))
      .map_err(|panic| *panic.downcast::<String>().expect("expected a formatted timeout panic"))
  };

  std::thread::scope(|scope| {
    // Both receives finish before either caller reads its result.
    // A then reads first, while B still has a result outstanding.
    let (a_arrived, a_ready) = channel();
    let (release_a, resume_a) = channel();
    let a = scope.spawn(move || call(first, a_arrived, resume_a));
    a_ready.recv_timeout(WAIT).expect("A did not finish its receive");
    let (b_arrived, b_ready) = channel();
    let (release_b, resume_b) = channel();
    let b = scope.spawn(move || call(second, b_arrived, resume_b));
    b_ready.recv_timeout(WAIT).expect("B did not finish its receive");
    release_a.send(()).unwrap();
    let first_result = a.join().unwrap();
    release_b.send(()).unwrap();
    [first_result, b.join().unwrap()]
  })
}

#[test]
fn an_over_limit_set_state_keeps_its_result_across_a_valid_call() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(
    interleaved_results(1, (None, Some(over)), (Some(1), Some(Duration::from_millis(100)))),
    [Err(fsm_timer_too_far_message("FSM state timeout", over)), Ok(())]
  );
}

#[test]
fn a_valid_set_state_cannot_take_the_other_callers_over_limit_result() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(
    interleaved_results(1, (None, Some(Duration::from_millis(100))), (Some(1), Some(over))),
    [Ok(()), Err(fsm_timer_too_far_message("FSM state timeout", over))]
  );
}

#[test]
fn over_limit_default_keeps_its_result_across_a_normal_call() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(
    interleaved_results(1, (Some(2), None), (Some(1), None)),
    [Err(fsm_timer_too_far_message("FSM state timeout", over)), Ok(())]
  );
}

#[test]
fn normal_call_cannot_take_the_other_callers_over_limit_default() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(
    interleaved_results(1, (None, None), (Some(2), None)),
    [Ok(()), Err(fsm_timer_too_far_message("FSM state timeout", over))]
  );
}

#[test]
fn missing_state_result_survives_a_later_registered_transition() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(interleaved_results(9, (None, Some(over)), (Some(1), Some(Duration::from_millis(100)))), [Ok(()), Ok(())]);
}

#[test]
fn unwinding_after_receive_discards_only_this_callers_result() {
  let mut system = system_with_calling_thread("UnwindSetState");
  let fsm = TestFsmRef::new(&mut system, timer_fsm);
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  for delay in [Some(over), None] {
    let (arrived, ready) = channel();
    let (release, resume) = channel();
    drop(release);
    RESULT_LATCH.set(Some((arrived, resume)));
    let panic = catch_unwind(AssertUnwindSafe(|| fsm.set_state(Some(2), None, delay))).unwrap_err();
    ready.recv_timeout(WAIT).unwrap();
    assert!(panic.downcast_ref::<String>().unwrap().contains("caller was not released"));
    fsm.set_state(Some(1), None, None);
  }
}

#[test]
fn a_stop_after_receive_preserves_the_callers_result() {
  let mut system = system_with_calling_thread("StoppedAfterSetState");
  let fsm = TestFsmRef::new(&mut system, timer_fsm);
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  std::thread::scope(|scope| {
    let (arrived, ready) = channel();
    let (release, resume) = channel();
    let target = &fsm;
    let caller = scope.spawn(move || {
      RESULT_LATCH.set(Some((arrived, resume)));
      catch_unwind(AssertUnwindSafe(|| target.set_state(None, None, Some(over))))
    });
    ready.recv_timeout(WAIT).unwrap();
    system.stop(&fsm.actor_ref());
    system.run_until_idle();
    assert!(system.is_actor_terminated(&fsm.actor_ref()));
    release.send(()).unwrap();
    let panic = caller.join().unwrap().unwrap_err();
    assert_eq!(*panic.downcast::<String>().unwrap(), fsm_timer_too_far_message("FSM state timeout", over));
  });
}
