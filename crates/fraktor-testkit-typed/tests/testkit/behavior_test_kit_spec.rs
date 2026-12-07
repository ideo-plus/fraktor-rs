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

// Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/
// BehaviorTestKitSpec.scala.

use std::{
  convert::Infallible,
  panic::{self, AssertUnwindSafe},
  sync::{Arc, OnceLock},
  time::Duration,
};

use fraktor_actor_kernel::kernel::scheduler::Cancellable;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, Terminated},
  logging::LogLevel,
  timer::{TimerKey, TimerMode},
};
use fraktor_testkit_typed::behavior_test_kit::{
  BehaviorTestKit, CapturedLogEvent, Effect, Scheduled, Spawned, SpawnedAnonymous, TestInbox, TimerScheduled,
};

/// The commands of the original `Parent` that the typed context supports so
/// far: spawning, stopping, watching children (#1333), timers and
/// `schedule_once` (#1335), and logging (#1336). The others come with the
/// context operations they need (#1334, #1337, #1338, #1363).
#[derive(Clone, Debug, PartialEq)]
enum Command {
  SpawnChild,
  SpawnChildren(usize),
  SpawnAnonymous(usize),
  /// The original types the child as `ActorRef[String]`; stopping does not
  /// use the message type.
  StopChild(ActorRef<Infallible>),
  SpawnAndWatchUnwatch(String),
  SpawnAndWatchWith(String),
  SpawnSession(ActorRef<ActorRef<String>>, ActorRef<String>),
  /// The original replies with `Done`; `()` plays its part.
  KillSession(ActorRef<String>, ActorRef<()>),
  Log(String),
  Schedule {
    key: TimerKey,
    delay: Duration,
    mode: TimerMode,
    cmd: Box<Command>,
  },
  CancelSchedule(TimerKey),
  IsTimerActive(TimerKey, ActorRef<bool>),
  ScheduleOnce {
    delay: Duration,
    target: ActorRef<String>,
    message: String,
    reply_to: ActorRef<Arc<dyn Cancellable>>,
  },
}

/// The original `Parent.init` wrapped in `Behaviors::with_timers` (#1335), with
/// the commands of [`Command`] and the `Terminated` signal handler (#1336). The
/// original fails on a command it does not expect, such as spawning no
/// children.
fn parent_init() -> Behavior<Command> {
  Behaviors::with_timers(|timers| {
    Behaviors::receive_with_signal(
      move |context, command: Command| {
        match command {
          | Command::SpawnChild => {
            context.spawn(child_initial(), "child");
          },
          | Command::SpawnChildren(number_of_children) if number_of_children > 0 => {
            for index in 0..number_of_children {
              context.spawn(child_initial(), &format!("child{index}"));
            }
          },
          | Command::SpawnAnonymous(number_of_children) if number_of_children > 0 => {
            for _ in 0..number_of_children {
              context.spawn_anonymous(child_initial());
            }
          },
          | Command::StopChild(child) => context.stop(&child),
          | Command::SpawnAndWatchUnwatch(name) => {
            let child = context.spawn(child_initial(), &name);
            context.watch(&child);
            context.unwatch(&child);
          },
          | Command::SpawnAndWatchWith(ref name) => {
            let child = context.spawn(child_initial(), name);
            context.watch_with(&child, command.clone());
          },
          | Command::SpawnSession(reply_to, session_handler) => {
            let session = context.spawn_anonymous(Behaviors::receive_message(move |message: String| {
              session_handler.tell(message);
              Behaviors::same()
            }));
            reply_to.tell(session);
          },
          | Command::KillSession(session, reply_to) => {
            context.stop(&session);
            reply_to.tell(());
          },
          | Command::Log(what) => {
            context.log().info(&what);
          },
          | Command::Schedule { key, delay, mode, cmd } => match mode {
            | TimerMode::SingleMode => timers.start_single_timer(key, *cmd, delay),
            | TimerMode::FixedDelayMode => timers.start_timer_with_fixed_delay_with_initial(key, *cmd, delay, delay),
            | TimerMode::FixedDelayModeWithInitialDelay(initial_delay) => {
              timers.start_timer_with_fixed_delay_with_initial(key, *cmd, initial_delay, delay);
            },
            | TimerMode::FixedRateMode => timers.start_timer_at_fixed_rate_with_initial(key, *cmd, delay, delay),
            | TimerMode::FixedRateModeWithInitialDelay(initial_delay) => {
              timers.start_timer_at_fixed_rate_with_initial(key, *cmd, initial_delay, delay);
            },
          },
          | Command::CancelSchedule(key) => {
            timers.cancel(key);
          },
          | Command::IsTimerActive(key, reply_to) => {
            reply_to.tell(timers.is_timer_active(key));
          },
          | Command::ScheduleOnce { delay, target, message, reply_to } => {
            let cancellable = context.schedule_once(delay, &target, message);
            reply_to.tell(cancellable);
          },
          | unexpected => panic!("Unexpected command: {unexpected:?}"),
        }
        Behaviors::same()
      },
      |context, signal| match signal {
        | Signal::Terminated(_) | Signal::ChildFailed(_) => {
          context.log().debug("Terminated");
          Behaviors::same()
        },
        | _ => Behaviors::unhandled(),
      },
    )
  })
}

/// The original `Child.Action`, a sealed trait with no case.
type Action = Infallible;

/// The original `Child.initial`. It is one value, as the original `val` is:
/// an effect compares the spawned behavior by identity.
fn child_initial() -> Behavior<Action> {
  static INITIAL: OnceLock<Behavior<Action>> = OnceLock::new();
  INITIAL.get_or_init(|| Behaviors::receive(|_, message: Action| match message {})).clone()
}

fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
  match (payload.downcast_ref::<String>(), payload.downcast_ref::<&str>()) {
    | (Some(message), _) => message.clone(),
    | (None, Some(message)) => (*message).to_owned(),
    | (None, None) => String::new(),
  }
}

// BehaviorTestKit must "allow expecting NoEffects by type".
#[test]
fn behavior_test_kit_must_allow_expecting_no_effects_by_type() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.expect_effect_matching(|effect| matches!(effect, Effect::NoEffects).then_some(()));
}

// BehaviorTestKit must "allow expecting NoEffects".
#[test]
fn behavior_test_kit_must_allow_expecting_no_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.expect_effect(&Effect::NoEffects);
}

// BehaviorTestKit must "return if effects have taken place".
#[test]
fn behavior_test_kit_must_return_if_effects_have_taken_place() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  assert!(!testkit.has_effects());
  testkit.run(Command::SpawnAnonymous(1));
  assert!(testkit.has_effects());
}

// BehaviorTestKit must "allow assertions using partial functions - no match".
#[test]
fn behavior_test_kit_must_allow_assertions_using_partial_functions_no_match() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnChildren(1));
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    testkit.expect_effect_matching(|effect| matches!(effect, Effect::SpawnedAnonymous(_)).then_some(()));
  }));
  let Err(payload) = outcome else { panic!("the effect was expected not to match") };
  let message = panic_message(payload.as_ref());
  assert!(message.starts_with("expected matching effect but got: "), "{message}");
}

// BehaviorTestKit must "allow assertions using partial functions - match".
#[test]
fn behavior_test_kit_must_allow_assertions_using_partial_functions_match() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnChildren(1));
  let child_name = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.child_name().to_owned()),
    | _ => None,
  });
  assert_eq!(child_name, "child0");
}

// BehaviorTestKit must "allow assertions using partial functions - match on NoEffect".
#[test]
fn behavior_test_kit_must_allow_assertions_using_partial_functions_match_on_no_effect() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let has_effects = testkit.expect_effect_matching(|effect| match effect {
    | Effect::NoEffects => Some(false),
    | _ => None,
  });
  assert!(!has_effects);
}

// BehaviorTestKit's spawn must "create children when no props specified".
#[test]
fn behavior_test_kit_spawn_must_create_children_when_no_props_specified() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnChildren(2));
  let effects = testkit.retrieve_all_effects();
  assert_eq!(
    effects,
    vec![
      Effect::Spawned(Spawned::new(child_initial(), "child0")),
      Effect::Spawned(Spawned::new(child_initial(), "child1")),
    ]
  );
}

// BehaviorTestkit's spawnAnonymous must "create children when no props specified and record
// effects".
#[test]
fn behavior_test_kit_spawn_anonymous_must_create_children_when_no_props_specified_and_record_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnAnonymous(2));
  let effects = testkit.retrieve_all_effects();
  assert_eq!(
    effects,
    vec![
      Effect::SpawnedAnonymous(SpawnedAnonymous::new(child_initial())),
      Effect::SpawnedAnonymous(SpawnedAnonymous::new(child_initial())),
    ]
  );
}

// BehaviorTestKit's watch must "record effects for watching and unwatching".
#[test]
fn behavior_test_kit_watch_must_record_effects_for_watching_and_unwatching() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnAndWatchUnwatch("hello".to_owned()));
  let child = testkit.child_inbox_named::<Action>("hello").actor_ref().to_nothing();
  assert_eq!(
    testkit.retrieve_all_effects(),
    vec![
      Effect::Spawned(Spawned::new(child_initial(), "hello")),
      Effect::Watched(child.clone()),
      Effect::Unwatched(child),
    ]
  );
}

// BehaviorTestKit's watch must "record effects for watchWith".
#[test]
fn behavior_test_kit_watch_must_record_effects_for_watch_with() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let spawn_and_watch_with = Command::SpawnAndWatchWith("hello".to_owned());
  testkit.run(spawn_and_watch_with.clone());
  let child = testkit.child_inbox_named::<Action>("hello").actor_ref().to_nothing();
  assert_eq!(
    testkit.retrieve_all_effects(),
    vec![Effect::Spawned(Spawned::new(child_initial(), "hello")), Effect::WatchedWith(child, spawn_and_watch_with),]
  );
}

// BehaviorTestKit's child actor support must "allow retrieving and killing".
#[test]
fn behavior_test_kit_child_actor_support_must_allow_retrieving_and_killing() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let h = TestInbox::<String>::new();

  let session_ref = testkit
    .run_ask::<ActorRef<String>>(|reply_to| Command::SpawnSession(reply_to, h.actor_ref().clone()))
    .receive_reply();

  let s = testkit.expect_effect_matching(|effect| match effect {
    | Effect::SpawnedAnonymous(spawned) => Some(spawned.clone()),
    | _ => None,
  });
  // must be able to get the created ref, even without explicit reply
  assert!(s.child_ref().is_some_and(|child| *child == session_ref));

  let session = testkit.child_test_kit(&session_ref);
  session.run("hello".to_owned());
  assert_eq!(h.receive_all(), vec!["hello".to_owned()]);

  testkit.run_ask(|reply_to| Command::KillSession(session_ref.clone(), reply_to)).expect_reply(());

  testkit.expect_effect_matching(|effect| matches!(effect, Effect::Stopped(_)).then_some(()));
}

// BehaviorTestKit's child actor support must "stop and restart a named child".
#[test]
fn behavior_test_kit_child_actor_support_must_stop_and_restart_a_named_child() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnChild);
  let child = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.clone()),
    | _ => None,
  });

  let Some(child_ref) = child.child_ref() else { panic!("a recorded effect carries the child") };
  testkit.run(Command::StopChild(child_ref.clone()));
  testkit.expect_effect(&Effect::Stopped(child.child_name().to_owned()));

  testkit.run(Command::SpawnChild);
  let new_child = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.clone()),
    | _ => None,
  });
  assert_eq!(child.child_name(), new_child.child_name());
}

// BehaviorTestKit must "allow retrieving log messages issued by behavior".
#[test]
fn behavior_test_kit_must_allow_retrieving_log_messages_issued_by_behavior() {
  let what = "Hello!";
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::Log(what.to_owned()));
  assert_eq!(testkit.log_entries(), vec![CapturedLogEvent::new(LogLevel::Info, what)]);
}

// BehaviorTestKit must "allow clearing log messages issued by behavior".
#[test]
fn behavior_test_kit_must_allow_clearing_log_messages_issued_by_behavior() {
  let what = "Hi!";
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::Log(what.to_owned()));
  assert_eq!(testkit.log_entries(), vec![CapturedLogEvent::new(LogLevel::Info, what)]);
  testkit.clear_log();
  assert!(testkit.log_entries().is_empty());
}

// BehaviorTestKit's signal must "not throw thread validation errors when context log is accessed".
#[test]
fn behavior_test_kit_signal_must_not_throw_thread_validation_errors_when_context_log_is_accessed() {
  let other = TestInbox::<String>::new();
  let mut testkit = BehaviorTestKit::new(parent_init());
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    testkit.signal(&Signal::Terminated(Terminated::new(other.actor_ref())));
  }));
  assert!(outcome.is_ok(), "signal must not fail thread validation when accessing context.log");
  assert_eq!(testkit.log_entries(), vec![CapturedLogEvent::new(LogLevel::Debug, "Terminated")]);
}

// RED tests for #1361 (docs/pekko-differences.md row 189):
// Pekko v2.0.0 `StubbedActorContext.scala:115-129` constructs
// `BehaviorTestKitImpl` inside `spawn` / `spawnAnonymous`, which immediately
// starts the child's behavior. Side effects of `Behaviors.setup` and any panic
// during child start must be observable immediately after `spawn`, without
// calling `child_test_kit` or `child_inbox`.
#[test]
fn stubbed_actor_context_must_start_child_setup_immediately_on_spawn() {
  let started = TestInbox::<&'static str>::named("started");
  let started_ref = started.actor_ref().clone();
  let parent = Behaviors::receive(move |context, ()| {
    let notify = started_ref.clone();
    context.spawn(
      Behaviors::setup(move |_child_ctx| {
        notify.tell("child-started");
        Behaviors::empty::<()>()
      }),
      "eager-child",
    );
    Behaviors::same()
  });

  let mut testkit = BehaviorTestKit::new(parent);
  testkit.run(());

  assert_eq!(
    started.receive_all(),
    vec!["child-started"],
    "StubbedActorContext.scala:121-129 must start child behavior during spawn before child_test_kit is called",
  );
}

#[test]
fn stubbed_actor_context_must_propagate_child_start_panic_on_spawn() {
  let parent = Behaviors::receive(|context, ()| {
    context.spawn(
      Behaviors::setup(|_child_ctx| -> Behavior<()> {
        panic!("child setup boom");
      }),
      "failing-child",
    );
    Behaviors::same()
  });

  let mut testkit = BehaviorTestKit::new(parent);
  let result = panic::catch_unwind(AssertUnwindSafe(|| {
    testkit.run(());
  }));
  let payload =
    result.expect_err("child start panic must fail the parent's spawn immediately (StubbedActorContext.scala:121-129)");
  assert!(panic_message(payload.as_ref()).contains("child setup boom"));
}

// "timer support" must "schedule and cancel timers".
#[test]
fn timer_support_must_schedule_and_cancel_timers() {
  let mut testkit = BehaviorTestKit::new(parent_init());

  testkit.run_ask(|reply_to| Command::IsTimerActive(TimerKey::from("abc"), reply_to)).expect_reply(false);

  testkit.run(Command::Schedule {
    key: TimerKey::from("abc"),
    delay: Duration::from_secs(42),
    mode: TimerMode::SingleMode,
    cmd: Box::new(Command::SpawnChild),
  });
  let duration = testkit.expect_effect_matching(|effect| match effect {
    | Effect::TimerScheduled(scheduled)
      if scheduled.key() == &TimerKey::from("abc")
        && scheduled.msg() == &Command::SpawnChild
        && scheduled.mode() == TimerMode::SingleMode
        && !scheduled.overriding() =>
    {
      Some(scheduled.delay())
    },
    | _ => None,
  });
  assert_eq!(duration, Duration::from_secs(42));

  testkit.run_ask(|reply_to| Command::IsTimerActive(TimerKey::from("abc"), reply_to)).expect_reply(true);

  testkit.run(Command::CancelSchedule(TimerKey::from("abc")));
  let cancelled_key = testkit.expect_effect_matching(|effect| match effect {
    | Effect::TimerCancelled(key) => Some(key.clone()),
    | _ => None,
  });
  assert_eq!(cancelled_key, TimerKey::from("abc"));

  testkit.run_ask(|reply_to| Command::IsTimerActive(TimerKey::from("abc"), reply_to)).expect_reply(false);
}

// "timer support" must "schedule and fire timers".
#[test]
fn timer_support_must_schedule_and_fire_timers() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::Schedule {
    key: TimerKey::from("abc"),
    delay: Duration::from_secs(42),
    mode: TimerMode::SingleMode,
    cmd: Box::new(Command::SpawnChild),
  });
  let scheduled = testkit.expect_effect_matching(|effect| match effect {
    | Effect::TimerScheduled(scheduled)
      if scheduled.key() == &TimerKey::from("abc")
        && scheduled.msg() == &Command::SpawnChild
        && scheduled.mode() == TimerMode::SingleMode
        && !scheduled.overriding() =>
    {
      Some(scheduled.clone())
    },
    | _ => None,
  });
  assert_eq!(scheduled.delay(), Duration::from_secs(42));

  scheduled.send();
  testkit.run_one();
  testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) if spawned.child_name() == "child" => Some(()),
    | _ => None,
  });

  // no effect since the timer's mode was single, hence removed after fired
  scheduled.send();
  assert!(!testkit.self_inbox().has_messages());
}

// "timer support" must "schedule and fire timers multiple times".
#[test]
fn timer_support_must_schedule_and_fire_timers_multiple_times() {
  let delay = Duration::from_secs(42);
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::Schedule {
    key: TimerKey::from("abc"),
    delay,
    mode: TimerMode::FixedRateMode,
    cmd: Box::new(Command::SpawnChild),
  });
  let scheduled = testkit.expect_effect_matching(|effect| match effect {
    | Effect::TimerScheduled(scheduled)
      if scheduled.key() == &TimerKey::from("abc")
        && scheduled.msg() == &Command::SpawnChild
        && scheduled.mode() == TimerMode::FixedRateModeWithInitialDelay(delay)
        && !scheduled.overriding() =>
    {
      Some(scheduled.clone())
    },
    | _ => None,
  });
  assert_eq!(scheduled.delay(), delay);

  scheduled.send();
  testkit.run_one();
  let child = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) if spawned.child_name() == "child" => spawned.child_ref().cloned(),
    | _ => None,
  });

  testkit.run(Command::StopChild(child));
  testkit.expect_effect(&Effect::Stopped("child".to_owned()));

  // when scheduling with fixed rate the timer remains scheduled
  scheduled.send();
  testkit.run_one();
  testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) if spawned.child_name() == "child" => Some(()),
    | _ => None,
  });

  testkit.run(Command::CancelSchedule(TimerKey::from("abc")));
  testkit.expect_effect(&Effect::TimerCancelled(TimerKey::from("abc")));
}

// "BehaviorTestKit's scheduleOnce" must "return a Cancellable that follows the Cancellable contract".
#[test]
fn behavior_test_kit_schedule_once_must_return_a_cancellable_that_follows_the_cancellable_contract() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let target = TestInbox::<String>::named("target");
  let reply_to = TestInbox::<Arc<dyn Cancellable>>::named("cancellable");
  let delay = Duration::from_secs(42);

  testkit.run(Command::ScheduleOnce {
    delay,
    target: target.actor_ref().clone(),
    message: "hello".to_owned(),
    reply_to: reply_to.actor_ref().clone(),
  });

  testkit.expect_effect_matching(|effect| match effect {
    | Effect::Scheduled(scheduled)
      if scheduled.delay() == delay && scheduled.message_ref::<String>().map(String::as_str) == Some("hello") =>
    {
      Some(())
    },
    | _ => None,
  });

  let cancellable = reply_to.receive_message();
  assert!(!cancellable.is_cancelled());

  assert!(cancellable.cancel());
  assert!(cancellable.is_cancelled());

  assert!(!cancellable.cancel());
  assert!(cancellable.is_cancelled());
}
