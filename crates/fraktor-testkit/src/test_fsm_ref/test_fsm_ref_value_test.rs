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

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{ActorContext, Fsm, FsmState, FsmView, FSM_TIMER_MAX_DELAY};
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::setup::ActorSystemSetup;

use crate::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;

use super::TestFsmRef;

const OVER_LIMIT_MESSAGE: &str =
  "Task scheduled with [21474836] seconds delay, which is too far in future, maximum delay is [21474835] seconds";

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

type StateChange = (Option<i32>, Option<Duration>);
type SetStateResult = Result<Option<Duration>, String>;

fn drive_set_state(fsm: &TestFsmRef<i32, ()>, (state, delay): StateChange, after_ack: impl FnOnce()) -> SetStateResult {
  fsm.handle.set_state_on_caller(&fsm.system, state, None, delay, None, |acknowledged| {
    while !acknowledged() {
      assert!(fsm.system.run_one(), "the set_state probe was queued but never delivered");
    }
    after_ack();
  })
}

fn interleaved_results(initial: i32, first: StateChange, second: StateChange) -> [SetStateResult; 2] {
  let mut system = system_with_calling_thread("SetStateResults");
  let fsm = TestFsmRef::new(&mut system, move || {
    let mut machine = timer_fsm();
    machine.start_with(initial, ());
    machine
  });
  // Both moves use the same machine. The second request is acknowledged
  // before the first move, then applied before either result is examined.
  let mut first_result = None;
  let second_result = drive_set_state(&fsm, second, || {
    first_result = Some(drive_set_state(&fsm, first, || {}));
  });
  [first_result.expect("first move ran while the second request was outstanding"), second_result]
}

#[test]
fn an_over_limit_set_state_keeps_its_result_across_a_valid_call() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(
    interleaved_results(1, (None, Some(over)), (Some(1), Some(Duration::from_millis(100)))),
    [Ok(Some(over)), Ok(None)]
  );
}

#[test]
fn a_valid_set_state_cannot_take_the_other_callers_over_limit_result() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(
    interleaved_results(1, (None, Some(Duration::from_millis(100))), (Some(1), Some(over))),
    [Ok(None), Ok(Some(over))]
  );
}

#[test]
fn over_limit_default_keeps_its_result_across_a_normal_call() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(interleaved_results(1, (Some(2), None), (Some(1), None)), [Ok(Some(over)), Ok(None)]);
}

#[test]
fn normal_call_cannot_take_the_other_callers_over_limit_default() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(interleaved_results(1, (None, None), (Some(2), None)), [Ok(None), Ok(Some(over))]);
}

#[test]
fn missing_state_result_survives_a_later_registered_transition() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(
    interleaved_results(9, (None, Some(over)), (Some(1), Some(Duration::from_millis(100)))),
    [Ok(None), Ok(None)]
  );
}

#[test]
fn unwinding_after_receive_discards_only_this_callers_result() {
  let mut system = system_with_calling_thread("UnwindSetState");
  let fsm = TestFsmRef::new(&mut system, timer_fsm);
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  for delay in [Some(over), None] {
    let panic = catch_unwind(AssertUnwindSafe(|| fsm.set_state(Some(2), None, delay))).expect_err("over-limit delay");
    assert_eq!(*panic.downcast::<String>().unwrap(), OVER_LIMIT_MESSAGE);
    assert_eq!(fsm.state_name(), 2);
    fsm.set_state(Some(1), None, None);
    assert_eq!(fsm.state_name(), 1);
  }
}

#[test]
fn a_stop_after_receive_preserves_the_callers_result() {
  let mut system = system_with_calling_thread("StoppedAfterSetState");
  let fsm = TestFsmRef::new(&mut system, timer_fsm);
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  let result = drive_set_state(&fsm, (None, Some(over)), || {});
  system.stop(&fsm.actor_ref());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&fsm.actor_ref()));
  assert_eq!(result, Ok(Some(over)));
}
