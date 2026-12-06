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

// Ported from Pekko (Apache Pekko, actor-tests):
//   actor-tests/src/test/scala/org/apache/pekko/actor/FSMActorSpec.scala
//   (Pekko v2.0.0)
// Original test names are kept as comments next to the ported cases.
//
// Three of the nine cases are ported here, the ones that check
// `onTermination` on its own (#302). The others are not in this file yet:
// "unlock the lock" (`:120-169`) logs through the actor's own `log.warning`,
// "log termination" (`:171-187`) reads the error's logger name, the two
// `LoggingFSM` cases (`:263-313`, `:315-333`) need `LoggingFSM`, "allow
// transforming of state results" (`:335-352`) needs `transform`, and "allow
// cancelling stateTimeout by issuing forMax(Duration.Inf)" (`:354-384`) is a
// timing case. The termination contract of the first and of the
// `LoggingFSM` case is checked in `fsm_termination_test.rs`.
//
// The original's machines are `FSM[Int, Null]` and `FSM[String, Null]`, whose
// data type has the single value `null`; the port's data is `()`, which also
// has a single value. `FSM[Int, String]` starts with a `null` string, which is
// `None` of `Option<String>`.
//
// The original's handler sends the `StopEvent` itself. `FSM.Failure` carries
// any cause, so the port's `FsmStopReason` has no equality, and the handler
// sends a `StopEvent` of the test with the reason's name instead.

use core::time::Duration;

use std::sync::{Arc, OnceLock};

use fraktor_actor_kernel::kernel::actor::{
  ActorContext, CurrentState, Fsm, FsmState, FsmStopReason, FsmView, Props, SubscribeTransitionCallBack,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_fsm_ref::TestFsmRef;
use fraktor_testkit::test_kit::TestProbe;

const SPEC_SYSTEM_NAME: &str = "FSMActorSpec";

/// How long a case waits for the machine to process what it was sent.
const SETTLE_MAX: Duration = Duration::from_secs(3);

/// The `FSM.Reason` a handler saw, by name.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Reason {
  Normal,
  Shutdown,
  Failure,
}

impl Reason {
  fn of(reason: &FsmStopReason) -> Self {
    match reason {
      | FsmStopReason::Normal => Self::Normal,
      | FsmStopReason::Shutdown => Self::Shutdown,
      | FsmStopReason::Failure(_) => Self::Failure,
    }
  }
}

/// Original: `StopEvent(reason, currentState, stateData)`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct StopEvent<S, D> {
  reason: Reason,
  state: S,
  data: D,
}

fn word(event: &Message) -> Option<&'static str> {
  event.downcast_ref::<&'static str>().copied()
}

// "run onTermination upon ActorRef.stop()" (`:189-207`)
//
// The original counts a latch down in `preStart` and waits for it before the
// stop. The port's machine has no `preStart` of its own to override, so the
// case waits for the `CurrentState` a subscription answers, which the machine
// sends only once it has started. The subscriber is a probe of its own, so the
// test actor receives only what the handler sends.
#[test]
fn runs_on_termination_upon_actor_ref_stop() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let test_actor = spec.test_actor();
  let props = Props::new(move || {
    let test_actor = test_actor.clone();
    let mut fsm: Fsm<i32, ()> = Fsm::new();
    fsm.start_with(1, ());
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _data: &()| None);
    fsm.on_termination(move |_context, reason, state, data| {
      test_actor.tell(StopEvent { reason: Reason::of(reason), state: *state, data: *data }, test_actor.clone());
    });
    fsm
  });
  let fsm = spec.system_mut().actor_of(props);
  let mut started = TestProbe::new(spec.system_mut());
  fsm.tell(SubscribeTransitionCallBack(started.ref_handle()), started.ref_handle());
  let current: CurrentState<i32> = started.expect_msg_type();
  assert_eq!(current.state, 1, "the machine has started in state 1");

  spec.system_mut().stop(&fsm);

  let received: StopEvent<i32, ()> = spec.expect_msg_type();
  assert_eq!(received, StopEvent { reason: Reason::Shutdown, state: 1, data: () });
  spec.terminate();
}

// "run onTermination with updated state upon stop(reason, stateData)" (`:209-222`)
#[test]
fn runs_on_termination_with_updated_state_upon_stop_with_reason_and_data() {
  const EXPECTED: &str = "pigdog";
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let test_actor = spec.test_actor();
  let props = Props::new(move || {
    let test_actor = test_actor.clone();
    let mut fsm: Fsm<i32, Option<String>> = Fsm::new();
    fsm.start_with(1, None);
    fsm.when(
      1,
      |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, data: &Option<String>| match (
        event.downcast_ref::<i32>(),
        data,
      ) {
        | (Some(2), None) => {
          Some(FsmState::stop_with_reason_and_data(FsmStopReason::Normal, Some(EXPECTED.to_string())))
        },
        | _ => None,
      },
    );
    fsm.on_termination(move |_context, reason, state, data| {
      if matches!(reason, FsmStopReason::Normal) && *state == 1 && data.as_deref() == Some(EXPECTED) {
        test_actor.tell("green", test_actor.clone());
      }
    });
    fsm
  });
  let actor = spec.system_mut().actor_of(props);
  actor.tell(2_i32, spec.test_actor());
  spec.expect_msg(&"green");
  spec.terminate();
}

// "cancel all timers when terminated" (`:224-261`)
//
// The original's handler reads the timers through the `TestFSMRef` it is
// built into, by a lazy value. The port keeps the reference in a cell the
// handler reads once the reference exists. The original's `TestActorRef`
// handles a tell before the next line runs; until #259 the case waits for the
// machine to process what it was sent before it reads the timers.
#[test]
fn cancels_all_timers_when_terminated() {
  const TIMER_NAMES: [&str; 3] = ["timer-1", "timer-2", "timer-3"];
  type Machine = TestFsmRef<&'static str, ()>;

  fn check_timers_active(fsm: &Machine, active: bool) {
    for timer in TIMER_NAMES {
      assert_eq!(fsm.is_timer_active(timer), active, "timer {timer}");
    }
    assert_eq!(fsm.is_state_timer_active(), active, "state timer");
  }

  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let test_actor = spec.test_actor();
  let cell: Arc<OnceLock<Machine>> = Arc::new(OnceLock::new());
  let handler_cell = Arc::clone(&cell);
  let fsm_ref = TestFsmRef::new(spec.system_mut(), move || {
    let test_actor = test_actor.clone();
    let handler_cell = Arc::clone(&handler_cell);
    let mut fsm: Fsm<&'static str, ()> = Fsm::new();
    fsm.start_with("not-started", ());
    fsm.when(
      "not-started",
      |_context: &mut ActorContext<'_>, _view: &FsmView<&'static str>, event: &Message, _: &()| match word(event)? {
        | "start" => Some(FsmState::goto("started").replying("starting")),
        | _ => None,
      },
    );
    fsm.when_with_state_timeout(
      "started",
      Some(Duration::from_secs(10)),
      |_context: &mut ActorContext<'_>, _view: &FsmView<&'static str>, event: &Message, _: &()| match word(event)? {
        | "stop" => Some(FsmState::stop()),
        | _ => None,
      },
    );
    fsm.on_transition_with_view(|_context, view, from, to| {
      if (*from, *to) == ("not-started", "started") {
        for timer in TIMER_NAMES {
          view.start_single_timer(timer, Message::new(()), Duration::from_secs(10));
        }
      }
    });
    fsm.on_termination(move |_context, _reason, _state, _data| {
      let fsm = handler_cell.get().expect("the reference exists before the machine stops");
      check_timers_active(fsm, false);
      test_actor.tell("stopped", test_actor.clone());
    });
    fsm
  });
  let fsm = cell.get_or_init(|| fsm_ref);

  check_timers_active(fsm, false);

  fsm.tell("start", spec.test_actor());
  spec.expect_msg_within(Duration::from_secs(1), &"starting");
  let sentinel = fsm.send_sentinel();
  spec.await_cond(|| fsm.processed_sequence() >= sentinel, SETTLE_MAX);
  check_timers_active(fsm, true);

  fsm.tell("stop", spec.test_actor());
  spec.expect_msg_within(Duration::from_secs(1), &"stopped");
  spec.terminate();
}
