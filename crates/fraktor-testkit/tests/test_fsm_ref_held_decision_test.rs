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

//! `TestFsmRef` reads while the machine waits for its parent's decision on
//! a failure.
//!
//! Pekko's `TestFSMRef.stateName`, `stateData`, `isTimerActive` and
//! `isStateTimerActive` read the field off `underlyingActor`
//! (`TestFSMRef.scala`), which returns the retained failed instance without
//! a turn of the parent (`TestActorRef.scala:124-131`): a failure suspends
//! the mailbox and sends `Failed` to the parent but keeps the actor field
//! (`FaultHandling.scala:215-233`). The failed instance still holds the
//! state from before the failing message, because a state function or a
//! transition handler that throws leaves `currentState` untouched
//! (`FSM.scala` `makeTransition`), and its named timers, because they are
//! cancelled only by `postStop` from `preRestart` after the decision. The
//! failing ordinary message has already cancelled the state timer
//! (`FSM.scala:850-852`).
//!
//! The parent is a started actor, because the guardian decides inline and
//! leaves no window.

use core::time::Duration;

use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor::kernel::actor::{Actor, ActorContext, Fsm, FsmState, FsmView, Props};
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::supervision::{Directive, SupervisorStrategy};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_fsm_ref::TestFsmRef;

const SPEC_SYSTEM_NAME: &str = "TestFSMRefHeldDecision";

/// Long enough that no timer fires while a case runs.
const NEVER: Duration = Duration::from_secs(600);

#[derive(Clone, Debug, PartialEq)]
struct Data {
  generation: usize,
  label: &'static str,
}

/// Where the failing message makes the machine fail.
#[derive(Clone, Copy)]
enum FailIn {
  StateFunction,
  TransitionHandler,
}

fn failing_fsm(generation: usize, raised: Arc<AtomicUsize>) -> Fsm<u8, Data> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, Data { generation, label: "initial" });
  fsm.when(1, move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, data: &Data| {
    if event.downcast_ref::<&str>() == Some(&"advance") {
      return Some(FsmState::goto(2).using(Data { generation: data.generation, label: "advanced" }));
    }
    Some(FsmState::stay())
  });
  let state_raised = raised.clone();
  fsm.when(2, move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, data: &Data| {
    match event.downcast_ref::<&str>() {
      | Some(&"fail-in-state") => {
        state_raised.fetch_add(1, Ordering::Relaxed);
        panic!("held decision in the state function");
      },
      | Some(&"fail-in-transition") => {
        Some(FsmState::goto(3).using(Data { generation: data.generation, label: "never entered" }))
      },
      | _ => Some(FsmState::stay()),
    }
  });
  fsm.when(3, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &Data| {
    Some(FsmState::stay())
  });
  fsm.on_transition(move |_context: &mut ActorContext<'_>, from: &u8, to: &u8| {
    if (*from, *to) == (2, 3) {
      raised.fetch_add(1, Ordering::Relaxed);
      panic!("held decision in the transition handler");
    }
  });
  fsm
}

struct DecidingParent {
  decisions: Arc<AtomicUsize>,
  directive: Directive,
}

impl Actor for DecidingParent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let (decisions, directive) = (self.decisions.clone(), self.directive);
    SupervisorStrategy::one_for_one(10)
      .with_decider(move |_, _| {
        decisions.fetch_add(1, Ordering::Relaxed);
        directive
      })
      .with_logging_enabled(false)
  }
}

struct HeldDecision {
  spec: FraktorSpec,
  decisions: Arc<AtomicUsize>,
  fsm: TestFsmRef<u8, Data>,
}

impl HeldDecision {
  /// Moves the machine to state 2, arms a named timer and the state
  /// timer, fails the machine once, and stops before its parent runs, so
  /// the parent's `Failed` is queued and the decider has not been called.
  fn new(directive: Directive, fail_in: FailIn) -> Self {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let decisions = Arc::new(AtomicUsize::new(0));
    let parent_decisions = decisions.clone();
    let parent =
      spec.system_mut().actor_of(Props::new(move || DecidingParent { decisions: parent_decisions.clone(), directive }));
    spec.system_mut().run_until_idle();
    let (generations, raised) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let machine_raised = raised.clone();
    let factory = move || failing_fsm(generations.fetch_add(1, Ordering::Relaxed) + 1, machine_raised.clone());
    let fsm = TestFsmRef::with_supervisor(spec.system_mut(), factory, &parent);
    let dead_letters = spec.system().dead_letters();
    fsm.tell("advance", dead_letters.clone());
    spec.system_mut().run_until_idle();
    fsm.start_single_timer("named", Message::new("tick"), NEVER);
    fsm.set_state(None, None, Some(NEVER));
    assert_eq!(
      (fsm.state_name(), fsm.state_data(), fsm.is_timer_active("named"), fsm.is_state_timer_active()),
      (2, Data { generation: 1, label: "advanced" }, true, true),
      "fixed input: the machine stands in state 2 with both timers armed"
    );
    let failing = match fail_in {
      | FailIn::StateFunction => "fail-in-state",
      | FailIn::TransitionHandler => "fail-in-transition",
    };
    fsm.tell(failing, dead_letters);
    assert!(spec.system_mut().run_one(), "the machine handles its failing message");
    assert_eq!(raised.load(Ordering::Relaxed), 1, "fixed input: the machine has failed");
    assert_eq!(decisions.load(Ordering::Relaxed), 0, "fixed input: the parent's decision is still pending");
    assert!(!spec.system().is_actor_terminated(&fsm.actor_ref()), "fixed input: the machine is suspended, not stopped");
    Self { spec, decisions, fsm }
  }

  fn decisions(&self) -> usize {
    self.decisions.load(Ordering::Relaxed)
  }
}

#[derive(Debug, PartialEq)]
struct Reads {
  state_name: u8,
  state_data: Data,
  named_timer: bool,
  state_timer: bool,
}

fn read(fsm: &TestFsmRef<u8, Data>) -> Result<Reads, String> {
  panic::catch_unwind(AssertUnwindSafe(|| Reads {
    state_name: fsm.state_name(),
    state_data: fsm.state_data(),
    named_timer: fsm.is_timer_active("named"),
    state_timer: fsm.is_state_timer_active(),
  }))
  .map_err(|error| panic_message(&error))
}

fn panic_message(payload: &Box<dyn Any + Send>) -> String {
  if let Some(text) = payload.downcast_ref::<String>() {
    return text.clone();
  }
  if let Some(text) = payload.downcast_ref::<&'static str>() {
    return (*text).to_string();
  }
  "non-string panic".to_string()
}

/// The failed instance as Pekko's `underlyingActor` returns it: the state
/// from before the failing message, the named timer still standing, the
/// state timer cancelled by the failing message.
fn failed_instance() -> Reads {
  Reads { state_name: 2, state_data: Data { generation: 1, label: "advanced" }, named_timer: true, state_timer: false }
}

fn check_held_read(fail_in: FailIn) {
  let mut world = HeldDecision::new(Directive::Restart, fail_in);
  let reads = read(&world.fsm);
  let decisions_after_read = world.decisions();
  assert_eq!(
    (reads, decisions_after_read),
    (Ok(failed_instance()), 0),
    "Pekko reads the failed instance and leaves the parent's decision pending"
  );
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 1, "the parent's Failed was queued and is decided once the system runs");
  world.spec.terminate();
}

#[test]
fn held_read_after_a_state_function_failure_returns_the_failed_instance() {
  check_held_read(FailIn::StateFunction);
}

#[test]
fn held_read_after_a_transition_handler_failure_returns_the_failed_instance() {
  check_held_read(FailIn::TransitionHandler);
}

#[test]
fn read_after_a_restart_decision_returns_the_new_instance() {
  let mut world = HeldDecision::new(Directive::Restart, FailIn::StateFunction);
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 1);
  assert_eq!(
    read(&world.fsm),
    Ok(Reads {
      state_name: 1,
      state_data: Data { generation: 2, label: "initial" },
      named_timer: false,
      state_timer: false,
    })
  );
  world.spec.terminate();
}

#[test]
fn read_after_a_stop_decision_reports_the_terminated_machine() {
  let mut world = HeldDecision::new(Directive::Stop, FailIn::StateFunction);
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 1);
  assert!(world.spec.system().is_actor_terminated(&world.fsm.actor_ref()));
  let error = read(&world.fsm).expect_err("reading a stopped machine panics");
  assert!(error.contains("underlying actor is terminated"), "{error}");
  world.spec.terminate();
}

#[test]
fn read_after_a_resume_decision_keeps_the_failed_instance() {
  let mut world = HeldDecision::new(Directive::Resume, FailIn::StateFunction);
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 1);
  assert_eq!(read(&world.fsm), Ok(failed_instance()));
  world.spec.terminate();
}
