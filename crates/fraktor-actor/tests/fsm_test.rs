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

// Regression cases for `Fsm`.
//
// These are not ported from a Pekko test file and are not counted in the
// ledger. They pin parts of Pekko's `FSM` contract that the two ported cases
// (AbstractFSMActorTest and AbstractFSMWithStashActorTest) do not reach:
//
// - `stay().using(data)` replaces the data without telling the transition
//   handlers, and `goto` into the current state tells them.
// - A `goto` into a state with no state function keeps the machine running in
//   its current state: Pekko's `makeTransition` records the failure through
//   `terminate` but does not stop the actor.
// - The state timeout mark is matched by its generation alone (#356): the
//   case 8 shapes of FSMTimingSpec on a manual clock, with the next state
//   arming no timeout and arming its own.
// - `terminate` works only while no stop reason is recorded (#357,
//   `FSM.scala:933-948`). A move into a state with no state function records
//   the reason, and only a transition that succeeds clears it. The timer
//   operations a handler queued before it panicked reach the scheduler before
//   the cleanup, as Pekko's `startTimer` and `cancelTimer` act at once. A timer
//   left behind by a stopped machine fires once into a dead letter whose
//   sender is `deadLetters`. The expectations are the Pekko values of
//   docs/design/issue-198-fsm-timing-actor-ref.md, sections 11.3 and 11.8.
// - A restart whose new instance fails to start after its machine started a
//   timer leaves no dead letter, as Pekko runs the new instance's `postStop`;
//   a timer the old instance left with the reason recorded still fires once.
//   A machine whose initial state has no state function records the reason
//   in `pre_start`.

use core::time::Duration;

use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::adaptor::UnwindCatcher;
use fraktor_actor::kernel::actor::Logging::{Error, LogEvent};
use fraktor_actor::kernel::actor::{
  Actor, ActorContext, DeadLetter, Fsm, FsmState, FsmTimeout, FsmView, Props, StateTimeout,
};
use fraktor_actor::kernel::actor_path::ActorPath;
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::actor_system::ActorSystem;
use fraktor_actor::kernel::event::EventClass;
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::supervision::{Directive, FailureKind, RunOutcome, SupervisorStrategy};
use fraktor_actor::kernel::Clock;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_fsm_ref::TestFsmRef;
use fraktor_testkit::test_kit::TestProbe;

const SPEC_SYSTEM_NAME: &str = "FsmTest";

// In `start`: `stay` adds one to the data, `same` reports the data and goes to
// `start` again, `nowhere` goes to a state with no state function, and `next`
// goes to `next`. Every transition is reported to the probe.
fn counting_fsm(probe: ActorRef) -> Fsm<&'static str, u32> {
  let mut fsm = Fsm::new();
  let notices = probe.clone();
  fsm.on_transition(move |context: &mut ActorContext<'_>, from: &&'static str, to: &&'static str| {
    notices.tell(format!("{from}->{to}"), context.self_ref());
  });
  fsm.start_with("start", 0);
  fsm.when(
    "start",
    move |context: &mut ActorContext<'_>,
          _view: &fraktor_actor::kernel::actor::FsmView<&'static str>,
          event: &Message,
          data: &u32| {
      match *event.downcast_ref::<&'static str>()? {
        | "stay" => Some(FsmState::stay().using(data + 1)),
        | "same" => {
          probe.tell(format!("data={data}"), context.self_ref());
          Some(FsmState::goto("start"))
        },
        | "nowhere" => Some(FsmState::goto("nowhere")),
        | "next" => Some(FsmState::goto("next")),
        | _ => None,
      }
    },
  );
  fsm.when(
    "next",
    |_context: &mut ActorContext<'_>,
     _view: &fraktor_actor::kernel::actor::FsmView<&'static str>,
     _event: &Message,
     _data: &u32| None,
  );
  fsm.initialize();
  fsm
}

fn expect_text(probe: &mut TestProbe, expected: &str) {
  let received: String = probe.expect_msg_type();
  assert_eq!(received, expected);
}

#[test]
fn stay_using_replaces_the_data_silently_and_goto_the_same_state_notifies() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let probe_ref = probe.ref_handle();
  let fsm = spec.system_mut().actor_of(Props::new(move || counting_fsm(probe_ref.clone())));
  expect_text(&mut probe, "start->start");
  let sender = spec.system().dead_letters();

  fsm.tell("stay", sender.clone());
  fsm.tell("same", sender);

  expect_text(&mut probe, "data=1");
  expect_text(&mut probe, "start->start");
  spec.terminate();
}

#[test]
fn a_goto_into_an_unknown_state_keeps_the_machine_running_in_its_state() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let probe_ref = probe.ref_handle();
  let fsm = spec.system_mut().actor_of(Props::new(move || counting_fsm(probe_ref.clone())));
  expect_text(&mut probe, "start->start");
  let sender = spec.system().dead_letters();

  fsm.tell("nowhere", sender.clone());
  fsm.tell("next", sender);

  expect_text(&mut probe, "start->next");
  spec.terminate();
}

// ---------------------------------------------------------------------------
// A manual clock and a system whose failures reach the supervisor.
// ---------------------------------------------------------------------------

const CLOCK_SYSTEM_NAME: &str = "FsmClockTest";

/// A clock the test moves by hand. It starts at one second, as the
/// measurements of the design did.
#[derive(Clone)]
struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
  fn new() -> Self {
    Self(Arc::new(AtomicU64::new(Duration::from_secs(1).as_nanos() as u64)))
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

type Log = Arc<Mutex<Vec<String>>>;

/// A system with `UnwindCatcher`, so a panicking state function fails the
/// actor and its parent's strategy decides, a manual clock, a tester that
/// sends every event and records what it is sent back, and a record of
/// every `DeadLetter` by the name of its sender.
struct World {
  system: ActorSystem,
  clock: ManualClock,
  log: Log,
  dead: Log,
  tester: ActorRef,
}

impl World {
  fn new() -> Self {
    let mut system =
      ActorSystem::with_failure_catcher(CLOCK_SYSTEM_NAME, Arc::new(ChannelBoundary::new()), Arc::new(UnwindCatcher));
    let clock = ManualClock::new();
    system.set_clock(Arc::new(clock.clone()));
    let dead: Log = Log::default();
    let sink = dead.clone();
    let collector = system.function_ref("collector", move |_: &ActorRef, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        sink.lock().unwrap().push(letter.sender().path().name().to_string());
      }
    });
    system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>()).expect("the collector subscribes");
    let log: Log = Log::default();
    let replies = log.clone();
    let tester = system.function_ref("tester", move |_: &ActorRef, message: Message| {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        replies.lock().unwrap().push(format!("tester {text}"));
      }
    });
    Self { system, clock, log, dead, tester }
  }

  fn guardian(&self) -> ActorRef {
    let path =
      ActorPath::from_string(&format!("pekko://{CLOCK_SYSTEM_NAME}")).expect("the root path parses").with_child("user");
    self.system.resolve_actor_ref(&path)
  }

  /// Spawns `factory`'s machine under the user guardian with `strategy`.
  fn spawn<F>(&mut self, factory: F, strategy: SupervisorStrategy) -> ActorRef
  where
    F: Fn(Log) -> Fsm<u8, u32> + Send + Sync + 'static,
  {
    let log = self.log.clone();
    let props = Props::new(move || factory(log.clone()));
    let parent = self.guardian();
    let actor = self.system.downgrade().try_spawn_child(&parent, props, None, strategy).expect("the child spawns");
    self.system.run_until_idle();
    actor
  }

  /// Spawns `props` under the user guardian with `strategy`, for an actor
  /// that is not a bare machine.
  fn spawn_props(&mut self, props: Props, strategy: SupervisorStrategy) -> ActorRef {
    let parent = self.guardian();
    let actor = self.system.downgrade().try_spawn_child(&parent, props, None, strategy).expect("the child spawns");
    self.system.run_until_idle();
    actor
  }

  fn send(&mut self, actor: &ActorRef, event: &'static str) {
    actor.tell(event, self.tester.clone());
    self.system.run_until_idle();
  }

  fn advance(&mut self, by: Duration) {
    self.clock.advance(by);
    self.system.run_until_idle();
  }

  fn lines(&self, prefix: &str) -> Vec<String> {
    self.log.lock().unwrap().iter().filter(|line| line.starts_with(prefix)).cloned().collect()
  }

  /// The transitions the machine reported. `initialize()` reports `1->1`
  /// once per instance, so a second `1->1` means the actor restarted.
  fn transitions(&self) -> Vec<String> {
    self.lines("T ")
  }

  fn received(&self, event: &str) -> usize {
    let wanted = format!("recv {event}");
    self.log.lock().unwrap().iter().filter(|line| **line == wanted).count()
  }

  fn dead_letters(&self) -> Vec<String> {
    self.dead.lock().unwrap().clone()
  }
}

/// The sender name of a dead letter sent by `deadLetters` itself, as
/// Pekko's `Envelope` turns `noSender` into `deadLetters`.
const DEAD_LETTERS_NAME: &str = "deadLetters";

/// The state with no state function.
const NOWHERE: u8 = 9;

/// A delay one tick of 10 ms past the longest delay Pekko's scheduler
/// takes at its default tick (`FSM_TIMER_MAX_DELAY` plus 1 ns). The #362
/// cases use the constant itself; here only the start failure of `f1`
/// needs a delay over the limit.
const OVER_THE_LIMIT: Duration = Duration::from_nanos(21_474_836_470_000_001);

/// The machine of section 11.3: state 1 has a state function, state 9 has
/// none. Every event is recorded as `recv <event>` and every reported
/// transition as `T <from>-><to>`. The names of the events say what the
/// handler does; a `PoisonPill` timer is sent unwrapped, so when it fires
/// the instance it reaches stops, which is how a test sees from outside
/// that a timer was left behind.
fn reason_machine(log: Log) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, 0);
  let handler_log = log.clone();
  fsm.when(1, move |context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
    let text = event.downcast_ref::<&'static str>().copied().unwrap_or("?");
    handler_log.lock().unwrap().push(format!("recv {text}"));
    let start = |name: &str, message: &'static str, delay: Duration| {
      view.start_single_timer(name, Message::new(message), delay);
    };
    match text {
      | "miss" => Some(FsmState::goto(NOWHERE)),
      | "stay" => Some(FsmState::stay()),
      | "arm-miss" => {
        start("t", "tick", Duration::from_millis(100));
        Some(FsmState::goto(NOWHERE))
      },
      | "arm-repeat-miss" => {
        view.start_timer_with_fixed_delay("t", Message::new("tick"), Duration::from_millis(100));
        Some(FsmState::goto(NOWHERE))
      },
      | "active?" => {
        handler_log.lock().unwrap().push(format!("t active={}", view.is_timer_active("t")));
        Some(FsmState::goto(NOWHERE))
      },
      | "stop-arm-miss" => {
        start("t", "tick", Duration::from_millis(100));
        context.stop(&context.self_ref());
        Some(FsmState::goto(NOWHERE))
      },
      | "arm-x-pp" => {
        start("x", "PoisonPill", Duration::from_millis(100));
        Some(FsmState::stay())
      },
      | "arm-x-pp-miss" => {
        start("x", "PoisonPill", Duration::from_millis(100));
        Some(FsmState::goto(NOWHERE))
      },
      | "arm-x" => {
        start("x", "tick-x", Duration::from_millis(100));
        Some(FsmState::stay())
      },
      | "start-x-panic" => {
        start("x", "tick-x", Duration::from_millis(100));
        panic!("the handler fails after it starts x");
      },
      | "start-x-pp-panic" => {
        start("x", "PoisonPill", Duration::from_millis(100));
        panic!("the handler fails after it starts x");
      },
      | "cancel-x-panic" => {
        view.cancel_timer("x");
        panic!("the handler fails after it cancels x");
      },
      | "arm-p-pp-miss" => {
        start("p", "PoisonPill", Duration::from_secs(1));
        Some(FsmState::goto(NOWHERE))
      },
      | "new-arm-p" => {
        start("p", "tick-p", Duration::from_secs(5));
        Some(FsmState::stay())
      },
      | "new-cancel-p" => {
        view.cancel_timer("p");
        Some(FsmState::stay())
      },
      | "fail" => panic!("the handler fails"),
      | _ => Some(FsmState::stay()),
    }
  });
  fsm.on_transition(move |_context: &mut ActorContext<'_>, from: &u8, to: &u8| {
    log.lock().unwrap().push(format!("T {from}->{to}"));
  });
  fsm.initialize();
  fsm
}

fn restarting() -> SupervisorStrategy {
  SupervisorStrategy::default_strategy()
}

fn stopping() -> SupervisorStrategy {
  SupervisorStrategy::stopping_strategy()
}

const RESTARTED: [&str; 2] = ["T 1->1", "T 1->1"];

// ---------------------------------------------------------------------------
// #356: the state timeout mark is matched by its generation alone.
// ---------------------------------------------------------------------------

/// The `Tock` of FSMTimingSpec case 8, the named timer's message.
const TOCK: &str = "tock";

// Case 8 of FSMTimingSpec on a manual clock (section 10.2 and 11.2). In
// state 0, which has no timeout, `go` starts the named single timer "named"
// (`tock`, 100 ms) and goes to state 1, whose own timeout is also 100 ms,
// so the named timer is reserved first and fires first. In state 1,
// `tock` goes to state 2: with `rearm` it enters with state 2's own timeout
// of 300 ms, otherwise with `for_max(Infinite)`. A state timeout in state 1
// or 2 is recorded as `timed-out <state>`; state 2 then goes to state 0.
fn case_8_machine(log: Log, rearm: bool) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new();
  fsm.start_with(0, 0);
  fsm.when(0, |_context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
    if event.downcast_ref::<&'static str>() == Some(&"go") {
      view.start_single_timer("named", Message::new(TOCK), Duration::from_millis(100));
      return Some(FsmState::goto(1));
    }
    Some(FsmState::stay())
  });
  let in_one = log.clone();
  fsm.when_with_state_timeout(
    1,
    Some(Duration::from_millis(100)),
    move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
      if event.is::<StateTimeout>() {
        in_one.lock().unwrap().push("timed-out 1".to_string());
        return Some(FsmState::stay());
      }
      if event.downcast_ref::<&'static str>() == Some(&TOCK) {
        let next = FsmState::goto(2);
        return Some(if rearm { next } else { next.for_max(FsmTimeout::Infinite) });
      }
      Some(FsmState::stay())
    },
  );
  let in_two = log;
  fsm.when_with_state_timeout(
    2,
    Some(Duration::from_millis(300)),
    move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
      if event.is::<StateTimeout>() {
        in_two.lock().unwrap().push("timed-out 2".to_string());
        return Some(FsmState::goto(0));
      }
      Some(FsmState::stay())
    },
  );
  fsm.initialize();
  fsm
}

// #356, the shape that arms nothing: the stale state timeout mark of state
// 1 arrives after `tock` moved the machine to state 2 for `Infinite`, and
// is dropped. Green before and after the fix; it fails on a machine that
// forgets to advance the generation on a named mark once the
// `state_timer_armed` guard is gone (mutation M05, section 11.2).
#[test]
fn case_8_a_stale_state_timeout_is_dropped_when_the_next_state_arms_nothing() {
  let mut world = World::new();
  let actor = world.spawn(|log| case_8_machine(log, false), restarting());
  world.send(&actor, "go");

  world.advance(Duration::from_millis(100));
  assert!(world.lines("timed-out").is_empty(), "a stale state timeout was accepted: {:?}", world.lines("timed-out"));

  world.advance(Duration::from_secs(1));
  assert!(world.lines("timed-out").is_empty(), "a state timeout fired for Infinite: {:?}", world.lines("timed-out"));
}

// #356, the shape that arms again: the stale mark is dropped, and state 2's
// own timeout fires exactly once at its deadline (the positive control that
// state 2 really armed).
#[test]
fn case_8_a_stale_state_timeout_is_dropped_and_the_new_one_fires_once() {
  let mut world = World::new();
  let actor = world.spawn(|log| case_8_machine(log, true), restarting());
  world.send(&actor, "go");

  world.advance(Duration::from_millis(100));
  assert!(world.lines("timed-out").is_empty(), "a stale state timeout was accepted: {:?}", world.lines("timed-out"));

  world.advance(Duration::from_millis(300));
  assert_eq!(world.lines("timed-out"), ["timed-out 2"]);

  world.advance(Duration::from_millis(300));
  assert_eq!(world.lines("timed-out"), ["timed-out 2"]);
}

// ---------------------------------------------------------------------------
// #357: `terminate` and the stop reason.
// ---------------------------------------------------------------------------

// 0 (control): the first move into a state with no state function runs
// `terminate`, which cancels the timer the same handler started.
#[test]
fn the_first_move_into_a_missing_state_cancels_the_timers() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "arm-miss");
  world.send(&actor, "active?");
  assert_eq!(world.lines("t active"), ["t active=false"]);

  world.advance(Duration::from_millis(200));
  assert_eq!(world.received("tick"), 0);
}

// 1: once a move into a missing state has recorded the stop reason, a
// second one does not run `terminate`, so the timer started before it stays
// active and fires into the state function.
#[test]
fn a_second_move_into_a_missing_state_keeps_the_timers() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-miss");
  world.send(&actor, "active?");
  assert_eq!(world.lines("t active"), ["t active=true"]);

  world.advance(Duration::from_millis(100));
  assert_eq!(world.received("tick"), 1);
}

// The reason clears on a transition that succeeds: after a `stay`, the next
// move into a missing state runs `terminate` again. Paired with 1.
#[test]
fn a_successful_transition_clears_the_stop_reason() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-miss");
  world.send(&actor, "stay");
  world.send(&actor, "miss");
  world.send(&actor, "active?");
  assert_eq!(world.lines("t active"), ["t active=false"]);

  world.advance(Duration::from_millis(200));
  assert_eq!(world.received("tick"), 0);
}

// 2 and c2: with the reason recorded, `postStop`'s `terminate` does nothing
// either, so the timer fires once after the stop. The dead letter's sender
// is `deadLetters`, not the tester whose event armed the timer.
#[test]
fn a_timer_left_by_a_stop_with_the_reason_recorded_fires_once_into_a_dead_letter() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "stop-arm-miss");
  assert!(world.system.is_actor_terminated(&actor));
  assert!(world.dead_letters().is_empty(), "{:?}", world.dead_letters());

  world.advance(Duration::from_millis(200));
  assert_eq!(world.dead_letters(), [DEAD_LETTERS_NAME]);
}

// 3 and c3: the same after `system.stop`. The events come from the tester,
// and the dead letter's sender is still `deadLetters`.
#[test]
fn a_timer_left_by_system_stop_with_the_reason_recorded_fires_once_into_a_dead_letter() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-miss");
  world.system.stop(&actor);
  world.system.run_until_idle();
  assert!(world.system.is_actor_terminated(&actor));
  assert!(world.dead_letters().is_empty(), "{:?}", world.dead_letters());

  world.advance(Duration::from_millis(200));
  assert_eq!(world.dead_letters(), [DEAD_LETTERS_NAME]);
}

// 3r: a repeating timer left behind fires once into a dead letter and stops
// there, as Pekko's repeating task ends when its receiver is terminated.
#[test]
fn a_repeating_timer_left_by_a_stop_fires_only_once() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-repeat-miss");
  world.system.stop(&actor);
  world.system.run_until_idle();

  for _ in 0..5 {
    world.advance(Duration::from_millis(100));
  }
  assert_eq!(world.dead_letters(), [DEAD_LETTERS_NAME]);
}

// 4 and b3: with the reason recorded, the restart's `postStop` does not
// cancel the old instance's `PoisonPill` timer, which then stops the new
// instance.
#[test]
fn a_timer_left_by_a_restart_with_the_reason_recorded_reaches_the_new_instance() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-p-pp-miss");
  world.send(&actor, "fail");
  assert_eq!(world.transitions(), RESTARTED);
  assert!(!world.system.is_actor_terminated(&actor));

  world.advance(Duration::from_secs(1));
  assert!(world.system.is_actor_terminated(&actor), "the old instance's PoisonPill did not fire");
}

// b1: the old instance's timer runs apart from the new instance's timer of
// the same name: the new instance starting "p" does not replace it.
#[test]
fn a_new_instance_starting_the_same_name_leaves_the_old_instances_timer() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-p-pp-miss");
  world.send(&actor, "fail");
  world.send(&actor, "new-arm-p");
  assert_eq!(world.transitions(), RESTARTED);

  world.advance(Duration::from_secs(1));
  assert!(world.system.is_actor_terminated(&actor), "the new instance's start replaced the old instance's timer");
}

// b2: nor does the new instance cancelling "p" cancel it.
#[test]
fn a_new_instance_cancelling_the_same_name_leaves_the_old_instances_timer() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-p-pp-miss");
  world.send(&actor, "fail");
  world.send(&actor, "new-cancel-p");
  assert_eq!(world.transitions(), RESTARTED);

  world.advance(Duration::from_secs(1));
  assert!(world.system.is_actor_terminated(&actor), "the new instance's cancel cancelled the old instance's timer");
}

// a1: a cancel queued before the handler panicked takes effect, as Pekko's
// `cancelTimer` cancels at once: the `PoisonPill` timer does not reach the
// restarted instance.
#[test]
fn a_cancel_before_a_panic_takes_effect() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "arm-x-pp");
  world.send(&actor, "cancel-x-panic");
  assert_eq!(world.transitions(), RESTARTED);

  world.advance(Duration::from_millis(200));
  assert!(!world.system.is_actor_terminated(&actor), "a cancelled PoisonPill timer stopped the new instance");
}

// a3: the same with the reason recorded; the cancel does not depend on it.
#[test]
fn a_cancel_before_a_panic_takes_effect_with_the_reason_recorded() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-x-pp-miss");
  world.send(&actor, "cancel-x-panic");
  assert_eq!(world.transitions(), RESTARTED);

  world.advance(Duration::from_millis(200));
  assert!(!world.system.is_actor_terminated(&actor), "a cancelled PoisonPill timer stopped the new instance");
}

// a2p (control of a6p): a cancel before a panic under the stopping strategy
// leaves no timer to fire after the stop.
#[test]
fn a_cancel_before_a_panic_leaves_no_dead_letter_after_the_stop() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, stopping());
  world.send(&actor, "arm-x");
  world.send(&actor, "cancel-x-panic");
  assert!(world.system.is_actor_terminated(&actor));

  world.advance(Duration::from_millis(200));
  assert!(world.dead_letters().is_empty(), "{:?}", world.dead_letters());
}

// a4: a start queued before the handler panicked reaches the scheduler, as
// Pekko's `startTimer` schedules at once, and with the reason recorded the
// restart's `terminate` does not cancel it: the `PoisonPill` stops the new
// instance.
#[test]
fn a_start_before_a_panic_with_the_reason_recorded_survives_the_restart() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "start-x-pp-panic");
  assert_eq!(world.transitions(), RESTARTED);

  world.advance(Duration::from_millis(200));
  assert!(world.system.is_actor_terminated(&actor), "the PoisonPill timer started before the panic was lost");
}

// a6p: the same under the stopping strategy, with an ordinary message: the
// timer fires once after the stop into a dead letter from `deadLetters`.
#[test]
fn a_start_before_a_panic_with_the_reason_recorded_fires_after_the_stop() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, stopping());
  world.send(&actor, "miss");
  world.send(&actor, "start-x-panic");
  assert!(world.system.is_actor_terminated(&actor));

  world.advance(Duration::from_millis(200));
  assert_eq!(world.dead_letters(), [DEAD_LETTERS_NAME]);
}

// ---------------------------------------------------------------------------
// #450: named timer operations take effect before the next deadline sweep.
// ---------------------------------------------------------------------------

const NAMED_TIMER_DELAY: Duration = Duration::from_millis(100);
const BETWEEN_RESERVATIONS: Duration = Duration::from_millis(40);
const CANCEL_FAILURE: &str = "failure after cancelling poison";
const START_FAILURE: &str = "failure after arming poison";

fn named_timer_operation_machine(log: Log, clock: ManualClock, nested_receiver: ActorRef) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new();
  fsm.start_with(1, ());
  let handler_log = log.clone();
  fsm.when(1, move |context, view, message, _| {
    let event = message.downcast_ref::<&'static str>().copied().expect("a test event or named timer payload");
    handler_log.lock().unwrap().push(format!("recv {event}"));
    let arm_poison_pill = || {
      view.start_single_timer("poison", Message::new("PoisonPill"), NAMED_TIMER_DELAY);
    };
    match event {
      | "arm-poison" => arm_poison_pill(),
      | "cancel-and-panic" | "cancel-advance-and-panic" | "cancel-and-receive-directly" => {
        assert!(view.is_timer_active("poison"));
        view.cancel_timer("poison");
        assert!(!view.is_timer_active("poison"));
        handler_log.lock().unwrap().push("cancelled poison".to_string());
        if event != "cancel-and-panic" {
          clock.advance(NAMED_TIMER_DELAY);
        }
        if event != "cancel-and-receive-directly" {
          panic!("{CANCEL_FAILURE}");
        }
        let outcome =
          context.system().receive_directly(&nested_receiver, Message::new("nested event"), context.self_ref());
        assert!(matches!(outcome, RunOutcome::Completed));
        handler_log.lock().unwrap().push("nested receive completed".to_string());
      },
      | "miss" => return Some(FsmState::goto(NOWHERE)),
      | "arm-poison-and-panic" => {
        arm_poison_pill();
        assert!(view.is_timer_active("poison"));
        handler_log.lock().unwrap().push("armed poison".to_string());
        panic!("{START_FAILURE}");
      },
      | "arm-two" => {
        view.start_single_timer("a", Message::new("tick-a"), NAMED_TIMER_DELAY);
        clock.advance(BETWEEN_RESERVATIONS);
        view.start_single_timer("b", Message::new("tick-b"), NAMED_TIMER_DELAY);
      },
      | "ping" => return Some(FsmState::stay().replying("pong")),
      | _ => {},
    }
    Some(FsmState::stay())
  });
  fsm.on_transition(move |_, from, to| log.lock().unwrap().push(format!("T {from}->{to}")));
  fsm.initialize();
  fsm
}

fn spawn_timer_operation_fsm(world: &mut World) -> ActorRef {
  // A parent with a mailbox handles Failed in a separate turn. A guardian
  // decides inline, which would close the first window before the clock moves.
  let parent = world.spawn_props(Props::empty(), restarting());
  let nested_receiver = parent.clone();
  let clock = world.clock.clone();
  let log = world.log.clone();
  let props = Props::new(move || named_timer_operation_machine(log.clone(), clock.clone(), nested_receiver.clone()));
  let clock = world.clock.clone();
  let log = world.log.clone();
  let strategy = restarting().with_decider(move |_, kind| {
    log.lock().unwrap().push(format!("decision {kind:?} at {} ms", clock.monotonic().as_millis()));
    match kind {
      | FailureKind::MessageHandling => Directive::Restart,
      | _ => Directive::Stop,
    }
  });
  let child = world
    .system
    .downgrade()
    .try_spawn_child(&parent, props, Some("timer-fsm"), strategy)
    .expect("the FSM child spawns");
  world.system.run_until_idle();
  assert_eq!(world.transitions(), ["T 1->1"]);
  child
}

fn run_to_pending_timer_failure(world: &mut World, child: &ActorRef, event: &'static str) {
  let log = world.log.clone();
  let errors = world.system.function_ref("timer-failures", move |_, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      log.lock().unwrap().push(format!("supervised failure {}", error.message()));
    }
  });
  world
    .system
    .event_stream()
    .subscribe(Some(errors), EventClass::of::<Error>())
    .expect("the error recorder subscribes");
  world.system.run_until_idle();

  child.tell(event, world.tester.clone());
  assert!(world.system.run_one(), "the child received no message");
  assert_eq!(world.received(event), 1);
  assert!(world.lines("decision ").is_empty(), "the parent has already handled Failed");
  assert!(world.lines("supervised failure ").is_empty());
  assert_eq!(world.transitions(), ["T 1->1"]);
  assert!(!world.system.is_actor_terminated(child));
}

fn assert_one_timer_failure_restart(world: &World, at_ms: u64, cause: &str) {
  assert_eq!(world.lines("decision "), [format!("decision MessageHandling at {at_ms} ms")]);
  assert_eq!(world.lines("supervised failure "), [format!("supervised failure {cause}")]);
  assert_eq!(world.transitions(), RESTARTED);
}

fn assert_timer_operation_child_answers_ping(world: &mut World, child: &ActorRef) {
  world.send(child, "ping");
  assert_eq!(
    (world.system.is_actor_terminated(child), world.lines("tester ")),
    (false, vec![String::from("tester pong")]),
    "the cancelled PoisonPill must leave the child alive and able to answer"
  );
}

#[test]
fn cancelled_poison_pill_does_not_fire_while_the_parent_has_yet_to_decide() {
  let mut world = World::new();
  let child = spawn_timer_operation_fsm(&mut world);
  world.send(&child, "arm-poison");
  run_to_pending_timer_failure(&mut world, &child, "cancel-and-panic");
  assert_eq!(world.lines("cancelled "), ["cancelled poison"]);
  assert_eq!(world.clock.monotonic(), Duration::from_secs(1));

  // The next drive first sweeps timers at the old deadline, then runs the parent.
  world.advance(NAMED_TIMER_DELAY);
  assert_one_timer_failure_restart(&world, 1100, CANCEL_FAILURE);
  assert_timer_operation_child_answers_ping(&mut world, &child);
}

#[test]
fn cancelled_poison_pill_does_not_fire_on_the_failing_receive_exit() {
  let mut world = World::new();
  let child = spawn_timer_operation_fsm(&mut world);
  world.send(&child, "arm-poison");
  run_to_pending_timer_failure(&mut world, &child, "cancel-advance-and-panic");
  assert_eq!(world.lines("cancelled "), ["cancelled poison"]);
  // The handler advanced the clock before unwinding. The first sweep
  // ran at the old deadline, before the parent handled the failure.
  assert_eq!(world.clock.monotonic(), Duration::from_millis(1100));
  world.system.run_until_idle();
  assert_one_timer_failure_restart(&world, 1100, CANCEL_FAILURE);
  assert_timer_operation_child_answers_ping(&mut world, &child);
}

#[test]
fn a_timer_started_before_panicking_keeps_its_initial_deadline_across_restart() {
  let mut world = World::new();
  let child = spawn_timer_operation_fsm(&mut world);
  // The missing state records the stop reason, so cleanup preserves the
  // old instance's valid reservation. The raw PoisonPill exposes its deadline.
  world.send(&child, "miss");
  run_to_pending_timer_failure(&mut world, &child, "arm-poison-and-panic");
  assert_eq!(world.lines("armed "), ["armed poison"]);
  assert_eq!(world.clock.monotonic(), Duration::from_secs(1));
  world.advance(Duration::from_millis(40));
  assert_one_timer_failure_restart(&world, 1040, START_FAILURE);
  assert!(!world.system.is_actor_terminated(&child));

  let stopped = [59, 1, 39, 1].map(|ms| {
    world.advance(Duration::from_millis(ms));
    world.system.is_actor_terminated(&child)
  });
  assert_eq!(stopped, [false, true, true, true], "child stopped at elapsed ms [99, 100, 139, 140]");
}

#[test]
fn two_timers_started_during_one_receive_each_keep_their_reservation_time() {
  let mut world = World::new();
  let child = spawn_timer_operation_fsm(&mut world);
  world.send(&child, "arm-two");
  assert_eq!(world.received("arm-two"), 1);
  assert_eq!(world.clock.monotonic(), Duration::from_millis(1040));
  assert!(world.lines("decision ").is_empty());
  assert_eq!(world.transitions(), ["T 1->1"]);

  let deliveries = [59, 1, 39, 1, 100].map(|ms| {
    world.advance(Duration::from_millis(ms));
    (world.received("tick-a"), world.received("tick-b"))
  });
  assert_eq!(
    deliveries,
    [(0, 0), (1, 0), (1, 0), (1, 1), (1, 1)],
    "cumulative deliveries of A and B at elapsed ms [99, 100, 139, 140, 240]"
  );
  assert_eq!(world.lines("recv tick-"), ["recv tick-a", "recv tick-b"]);
}

#[test]
fn cancelled_poison_pill_does_not_fire_during_a_nested_direct_receive() {
  let mut world = World::new();
  let child = spawn_timer_operation_fsm(&mut world);
  world.send(&child, "arm-poison");
  // The nested direct receive runs a deadline sweep before the outer FSM
  // returns stay. This cancellation must take effect before that sweep.
  world.send(&child, "cancel-and-receive-directly");
  assert_eq!(world.received("cancel-and-receive-directly"), 1);
  assert_eq!(world.lines("cancelled "), ["cancelled poison"]);
  assert_eq!(world.lines("nested receive "), ["nested receive completed"]);
  assert_eq!(world.clock.monotonic(), Duration::from_millis(1100));
  assert!(world.lines("decision ").is_empty());
  assert_eq!(world.transitions(), ["T 1->1"]);
  assert_timer_operation_child_answers_ping(&mut world, &child);
}

// f1: a machine that fails to start does not run `postStop`, as Pekko clears
// the actor of a failed creation (`clearOutActorIfNonNull`), so the timer the
// initial transition started is left behind and fires once into a dead
// letter from `deadLetters`. The start fails because state 1's own timeout
// is over the limit Pekko's scheduler takes (#362).
#[test]
fn a_timer_started_before_a_failed_start_fires_once_into_a_dead_letter() {
  let mut world = World::new();
  let actor = world.spawn(
    |log| {
      let mut fsm = reason_machine(log);
      fsm.on_transition_with_view(|_context: &mut ActorContext<'_>, view: &FsmView<u8>, _from: &u8, _to: &u8| {
        view.start_single_timer("s", Message::new("tick-s"), Duration::from_millis(100));
      });
      fsm.when_with_state_timeout(
        1,
        Some(OVER_THE_LIMIT),
        |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| None,
      );
      fsm
    },
    restarting(),
  );
  assert!(world.system.is_actor_terminated(&actor), "the machine started with a state timeout over the limit");

  world.advance(Duration::from_millis(200));
  assert_eq!(world.dead_letters(), [DEAD_LETTERS_NAME]);
}

// ---------------------------------------------------------------------------
// #357: a restart whose new instance fails to start.
// ---------------------------------------------------------------------------

/// `reason_machine` with the timer `s` (300 ms) started on every reported
/// transition, the initial one of each instance included.
fn reason_machine_arming_s(log: Log) -> Fsm<u8, u32> {
  let mut fsm = reason_machine(log);
  fsm.on_transition_with_view(|_context: &mut ActorContext<'_>, view: &FsmView<u8>, _from: &u8, _to: &u8| {
    view.start_single_timer("s", Message::new("tick-s"), Duration::from_millis(300));
  });
  fsm
}

/// An actor that wraps a machine and hands it every lifecycle call. Its
/// own `pre_start` panics after the machine has started when `fail_start`
/// is set, so the machine's start, and the timer `s` it started, have
/// already happened when the start fails.
struct Wrapper {
  machine: Fsm<u8, u32>,
  fail_start: bool,
}

impl Actor for Wrapper {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    self.machine.pre_start(context);
    if self.fail_start {
      panic!("the wrapper fails to start after the machine started s");
    }
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    self.machine.receive(context, message);
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) {
    self.machine.post_stop_with_context(context);
  }
}

/// The props of a `Wrapper` whose second and later instances fail to
/// start, so a restart fails.
fn failing_restart_props(log: Log) -> Props {
  let instances = Arc::new(AtomicUsize::new(0));
  Props::new(move || {
    let instance = instances.fetch_add(1, Ordering::SeqCst) + 1;
    Wrapper { machine: reason_machine_arming_s(log.clone()), fail_start: instance >= 2 }
  })
}

// r1: the new instance of a restart started `s`, then its start failed.
// Pekko has already put the new instance in the cell (`ActorCell.newActor`,
// `ActorCell.scala:652`) when `postRestart` throws, so the stop runs its
// `postStop` (`FaultHandling.scala:254`), whose `terminate` cancels `s`:
// no dead letter.
#[test]
fn a_timer_started_by_the_new_instance_of_a_failed_restart_does_not_fire() {
  let mut world = World::new();
  let props = failing_restart_props(world.log.clone());
  let actor = world.spawn_props(props, restarting());
  world.send(&actor, "fail");
  assert_eq!(world.transitions(), RESTARTED, "the new instance's machine did not start");
  assert!(world.system.is_actor_terminated(&actor), "the failed restart did not stop the actor");

  world.advance(Duration::from_millis(450));
  assert!(world.dead_letters().is_empty(), "{:?}", world.dead_letters());
}

// r2: the old instance left `t` (100 ms) behind with the stop reason
// recorded, then the restart failed after the new instance started `s`
// (300 ms). `t` fires once into a dead letter, as the old instance's
// `terminate` did nothing; `s` is cancelled by the new instance's
// `postStop`, so no second dead letter follows.
#[test]
fn a_failed_restart_leaves_only_the_timer_the_old_instance_left_with_the_reason_recorded() {
  let mut world = World::new();
  let props = failing_restart_props(world.log.clone());
  let actor = world.spawn_props(props, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-miss");
  world.send(&actor, "fail");
  assert_eq!(world.transitions(), RESTARTED, "the new instance's machine did not start");
  assert!(world.system.is_actor_terminated(&actor), "the failed restart did not stop the actor");

  world.advance(Duration::from_millis(150));
  assert_eq!(world.dead_letters(), [DEAD_LETTERS_NAME], "the old instance's t did not fire once");

  world.advance(Duration::from_millis(300));
  assert_eq!(world.dead_letters(), [DEAD_LETTERS_NAME], "the new instance's s fired after the failed restart");
}

// 5 (`TestFsmRef`): `set_state` into a missing state runs `terminate` as a
// transition from inside does, with the same stop reason.
#[test]
fn test_fsm_ref_set_state_into_a_missing_state_follows_the_stop_reason() {
  let mut world = World::new();
  let fsm = TestFsmRef::new(&mut world.system, || reason_machine(Log::default()));
  world.system.run_until_idle();
  fsm.start_single_timer("x", Message::new("tick-x"), Duration::from_secs(60));
  world.system.run_until_idle();
  fsm.tell("miss", world.tester.clone());
  world.system.run_until_idle();
  assert!(!fsm.is_timer_active("x"), "the first move into a missing state left x active");

  fsm.start_single_timer("y", Message::new("tick-y"), Duration::from_secs(60));
  fsm.set_state(Some(NOWHERE), None, None);
  world.system.run_until_idle();
  assert!(fsm.is_timer_active("y"), "a move with the reason recorded cancelled y");

  fsm.set_state(Some(1), None, None);
  fsm.set_state(Some(NOWHERE), None, None);
  world.system.run_until_idle();
  assert!(!fsm.is_timer_active("y"), "a move after a successful transition left y active");
}

// The initial state has no state function: `pre_start` records the stop
// reason through `terminate`, as `initialize()` goes through
// `makeTransition` in Pekko (`FSM.scala:886-888`). With the reason
// recorded, a later `set_state` into the same missing state does not run
// `terminate`, so the timer started in between stays active.
#[test]
fn a_machine_starting_in_a_missing_state_records_the_stop_reason() {
  let mut world = World::new();
  let fsm = TestFsmRef::new(&mut world.system, || {
    let mut fsm: Fsm<u8, u32> = Fsm::new();
    fsm.start_with(NOWHERE, 0);
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
      Some(FsmState::stay())
    });
    fsm.initialize();
    fsm
  });
  world.system.run_until_idle();
  fsm.start_single_timer("x", Message::new("tick-x"), Duration::from_secs(60));
  world.system.run_until_idle();
  assert!(fsm.is_timer_active("x"), "x did not start");

  fsm.set_state(Some(NOWHERE), None, None);
  world.system.run_until_idle();
  assert!(fsm.is_timer_active("x"), "a move with the reason recorded at the start cancelled x");
}
