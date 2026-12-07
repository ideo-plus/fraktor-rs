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
  fmt,
  panic::{self, AssertUnwindSafe},
  sync::{Arc, OnceLock},
  time::Duration,
};

use fraktor_actor_kernel::kernel::scheduler::Cancellable;
use fraktor_actor_kernel::kernel::routing::TimeoutException;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, Terminated},
  logging::LogLevel,
  timer::{TimerKey, TimerMode},
};
use fraktor_testkit_typed::behavior_test_kit::{
  AskInitiated, BehaviorTestKit, CapturedLogEvent, Effect, Spawned, SpawnedAdapter, SpawnedAnonymous,
  SpawnedAnonymousAdapter, TestInbox,
};

#[derive(Clone)]
struct AdapterFn<U>(Arc<dyn Fn(U) -> Command + Send + Sync>);

impl<U> fmt::Debug for AdapterFn<U> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("AdapterFn(..)")
  }
}

impl<U> PartialEq for AdapterFn<U> {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Reproduce {
  times: usize,
}

#[derive(Clone, Debug, PartialEq)]
enum CookieDistributorCommand {
  GiveMeCookies { nr_cookies: usize, reply_to: ActorRef<CookiesForYou> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CookiesForYou {
  nr_cookies: usize,
}

/// The commands of the original `Parent` that the typed context supports so
/// far: spawning, stopping, watching children (#1333), message adapters and ask
/// (#1334), timers and `schedule_once` (#1335), and logging (#1336). The
/// others come with the context operations they need (#1337, #1338, #1363).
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
  SpawnAdapter,
  SpawnAdapterWithName(String),
  CreateMessageAdapterString(AdapterFn<String>, Option<ActorRef<ActorRef<String>>>),
  CreateMessageAdapterUsize(AdapterFn<usize>, Option<ActorRef<ActorRef<usize>>>),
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
  AskForCookiesFrom(ActorRef<CookieDistributorCommand>),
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
          | Command::SpawnAdapter => {
            context.spawn_message_adapter(|r: Reproduce| Command::SpawnAnonymous(r.times));
          },
          | Command::SpawnAdapterWithName(name) => {
            context.spawn_message_adapter_named(|r: Reproduce| Command::SpawnAnonymous(r.times), &name);
          },
          | Command::CreateMessageAdapterString(f, reply_to) => {
            let adaptor = context.message_adapter(move |s: String| (f.0)(s));
            if let Some(reply) = reply_to {
              reply.tell(adaptor);
            }
          },
          | Command::CreateMessageAdapterUsize(f, reply_to) => {
            let adaptor = context.message_adapter(move |n: usize| (f.0)(n));
            if let Some(reply) = reply_to {
              reply.tell(adaptor);
            }
          },
          | Command::Log(what) => {
            context.log().info(&what);
          },
          | Command::AskForCookiesFrom(distributor) => {
            let nr_cookies = 3;
            context.ask(
              &distributor,
              Duration::from_secs(10),
              move |reply_to| CookieDistributorCommand::GiveMeCookies { nr_cookies, reply_to },
              |result: Result<CookiesForYou, TimeoutException>| match result {
                | Ok(cfy) => Command::Log(format!("Got {} cookies from distributor", cfy.nr_cookies)),
                | Err(ex) => Command::Log(format!("Failed to get cookies: {}", ex.message())),
              },
            );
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

// BehaviorTestkit's spawnMessageAdapter must "create adapters without name and record effects".
#[test]
fn behavior_test_kit_spawn_message_adapter_must_create_adapters_without_name_and_record_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnAdapter);
  let effects = testkit.retrieve_all_effects();
  assert_eq!(effects, vec![Effect::SpawnedAnonymousAdapter(SpawnedAnonymousAdapter::new())]);
}

// BehaviorTestkit's spawnMessageAdapter must "create adapters with name and record effects".
#[test]
fn behavior_test_kit_spawn_message_adapter_must_create_adapters_with_name_and_record_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnAdapterWithName("adapter".to_owned()));
  let effects = testkit.retrieve_all_effects();
  assert_eq!(effects, vec![Effect::SpawnedAdapter(SpawnedAdapter::new("adapter"))]);
}

// BehaviorTestkit's messageAdapter must "create message adapters and record effects".
#[test]
fn behavior_test_kit_message_adapter_must_create_message_adapters_and_record_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::CreateMessageAdapterString(AdapterFn(Arc::new(|_: String| Command::SpawnChildren(1))), None));
  testkit.expect_effect_matching(|effect| match effect {
    | Effect::MessageAdapter(adapter) if adapter.is_for::<String>() => Some(()),
    | _ => None,
  });
}

// BehaviorTestkit's messageAdapter must "create message adapter and receive messages via the newly
// created adapter".
#[test]
fn behavior_test_kit_message_adapter_must_create_message_adapter_and_receive_messages_via_newly_created_adapter() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let reply_to = TestInbox::<ActorRef<usize>>::named("replyTo");
  testkit.run(Command::CreateMessageAdapterUsize(
    AdapterFn(Arc::new(Command::SpawnChildren)),
    Some(reply_to.actor_ref().clone()),
  ));
  testkit.expect_effect_matching(|effect| match effect {
    | Effect::MessageAdapter(adapter) if adapter.is_for::<usize>() => Some(()),
    | _ => None,
  });
  let adaptor_ref = reply_to.receive_message();
  adaptor_ref.tell(2);
  assert!(testkit.self_inbox().has_messages());
  testkit.run_one();
  let child0 = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.child_name().to_owned()),
    | _ => None,
  });
  assert_eq!(child0, "child0");
  let child1 = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.child_name().to_owned()),
    | _ => None,
  });
  assert_eq!(child1, "child1");
}

// BehaviorTestkit's run can "run behaviors with messages without canonicalization".
#[test]
fn behavior_test_kit_run_can_run_behaviors_with_messages_without_canonicalization() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnAdapterWithName("adapter".to_owned()));
  assert!(!testkit.current_behavior().is_same());
  assert!(testkit.returned_behavior().is_same());
}

// BehaviorTestKit's ask must "reify the ask for inspection".
#[test]
fn behavior_test_kit_ask_must_reify_the_ask_for_inspection() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  assert_eq!(
    effect,
    AskInitiated::expected::<CookieDistributorCommand, CookiesForYou>(cd_inbox.actor_ref(), Duration::from_secs(10))
  );
  let sent = cd_inbox.receive_message();
  assert_eq!(effect.ask_message_cloned::<CookieDistributorCommand>(), Some(sent));

  let success_response = effect.adapt_response(CookiesForYou { nr_cookies: 10 });
  match success_response {
    | Command::Log(what) => assert!(what.starts_with("Got 10 cookies"), "unexpected: {what}"),
    | other => panic!("expected Command::Log, got {other:?}"),
  }

  let timeout_response = effect.adapt_timeout();
  match timeout_response {
    | Command::Log(what) => {
      assert!(what.starts_with("Failed to get cookies: Ask timed out on ["), "unexpected: {what}");
    },
    | other => panic!("expected Command::Log, got {other:?}"),
  }
}

// BehaviorTestKit's ask must "allow the ask to be completed with success".
#[test]
fn behavior_test_kit_ask_must_allow_the_ask_to_be_completed_with_success() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  let CookieDistributorCommand::GiveMeCookies { nr_cookies: cookies_requested, .. } =
    effect.ask_message_cloned::<CookieDistributorCommand>().expect("ask message present");
  let cookies_given = cookies_requested;
  effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: cookies_given });

  assert!(!testkit.self_inbox().has_messages());
  let log_entries = testkit.log_entries();
  testkit.clear_log();
  assert_eq!(log_entries.len(), 1);
  assert_eq!(log_entries[0].message(), format!("Got {cookies_given} cookies from distributor"));
}

// BehaviorTestKit's ask must "allow the ask to be manually timed out".
#[test]
fn behavior_test_kit_ask_must_allow_the_ask_to_be_manually_timed_out() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  assert!(effect.ask_message_cloned::<CookieDistributorCommand>().is_some());

  effect.timeout(&mut testkit);

  assert!(!testkit.self_inbox().has_messages());
  let log_entries = testkit.log_entries();
  testkit.clear_log();
  assert_eq!(log_entries.len(), 1);
  assert!(
    log_entries[0].message().starts_with("Failed to get cookies: Ask timed out on ["),
    "unexpected log: {}",
    log_entries[0].message()
  );
}

// BehaviorTestKit's ask must "not allow a completed ask to be completed or timed out again".
#[test]
fn behavior_test_kit_ask_must_not_allow_a_completed_ask_to_be_completed_or_timed_out_again() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: 0 });

  let second_reply = panic::catch_unwind(AssertUnwindSafe(|| {
    effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: 1 });
  }));
  assert!(second_reply.is_err(), "completing an already-completed ask must fail");

  let late_timeout = panic::catch_unwind(AssertUnwindSafe(|| {
    effect.timeout(&mut testkit);
  }));
  assert!(late_timeout.is_err(), "timing out an already-completed ask must fail");

  let log_entries = testkit.log_entries();
  assert_eq!(log_entries.len(), 1);
  assert!(log_entries[0].message().starts_with("Got 0 cookies from distributor"));

  assert!(!testkit.has_effects());
  assert!(!testkit.self_inbox().has_messages());
}

// BehaviorTestKit's ask must "not allow a timed-out ask to be completed or timed out again".
#[test]
fn behavior_test_kit_ask_must_not_allow_a_timed_out_ask_to_be_completed_or_timed_out_again() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  effect.timeout(&mut testkit);

  let log_entries = testkit.log_entries();
  testkit.clear_log();
  assert_eq!(log_entries.len(), 1);
  assert!(log_entries[0].message().starts_with("Failed to get cookies: Ask timed out on ["));

  let late_reply = panic::catch_unwind(AssertUnwindSafe(|| {
    effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: 1 });
  }));
  assert!(late_reply.is_err(), "completing a timed-out ask must fail");

  let second_timeout = panic::catch_unwind(AssertUnwindSafe(|| {
    effect.timeout(&mut testkit);
  }));
  assert!(second_timeout.is_err(), "timing out an already-timed-out ask must fail");

  assert!(testkit.log_entries().is_empty());
  assert!(!testkit.has_effects());
  assert!(!testkit.self_inbox().has_messages());
}
