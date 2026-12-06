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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-testkit-typed/src/test/java/org/apache/pekko/actor/testkit/typed/javadsl/BehaviorTestKitTest.java
//
// Nine of the eighteen `@Test` methods are ported here. Eight wait on typed
// context operations not yet implemented (#1334 messageAdapter/ask, #1335
// timers/scheduleOnce, #1336 context log, #1337 typed Props), and one
// (`allowAssertionsUsingPartialFunctions`) is `@Disabled("Not supported for
// Java API")` with an empty body in the original.

use std::{convert::Infallible, sync::OnceLock};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_testkit_typed::behavior_test_kit::{BehaviorTestKit, Effect, Spawned, SpawnedAnonymous, TestInbox};

#[derive(Clone, Debug, PartialEq)]
enum Command {
  SpawnWatchAndUnWatch(String),
  SpawnAndWatchWith(String),
  SpawnSession(ActorRef<ActorRef<String>>, ActorRef<String>),
  KillSession(ActorRef<String>, ActorRef<()>),
  SpawnChildren(usize),
  SpawnChildrenAnonymous(usize),
}

type Action = Infallible;

fn child_initial() -> Behavior<Action> {
  static INITIAL: OnceLock<Behavior<Action>> = OnceLock::new();
  INITIAL.get_or_init(Behaviors::ignore).clone()
}

fn behavior() -> Behavior<Command> {
  Behaviors::setup(|_context| {
    Behaviors::receive(|context, message: Command| {
      match message {
        | Command::SpawnChildren(number_of_children) => {
          for index in 0..number_of_children {
            context.spawn(child_initial(), &format!("child{index}"));
          }
        },
        | Command::SpawnChildrenAnonymous(number_of_children) => {
          for _ in 0..number_of_children {
            context.spawn_anonymous(child_initial());
          }
        },
        | Command::SpawnWatchAndUnWatch(name) => {
          let child = context.spawn(child_initial(), &name);
          context.watch(&child);
          context.unwatch(&child);
        },
        | Command::SpawnAndWatchWith(ref name) => {
          let child = context.spawn(child_initial(), name);
          context.watch_with(&child, message.clone());
        },
        | Command::SpawnSession(reply_to, session_handler) => {
          let session = context.spawn_anonymous(Behaviors::receive_message(move |msg: String| {
            session_handler.tell(msg);
            Behaviors::same()
          }));
          reply_to.tell(session);
        },
        | Command::KillSession(session, reply_to) => {
          context.stop(&session);
          reply_to.tell(());
        },
      }
      Behaviors::same()
    })
  })
}

// "allowAssertionsOnEffectType" (lines 205-211)
#[test]
fn allow_assertions_on_effect_type() {
  let mut test = BehaviorTestKit::new(behavior());
  test.run(Command::SpawnChildren(1));
  let spawned = test.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.clone()),
    | _ => None,
  });
  assert_eq!("child0", spawned.child_name());
}

// "allowExpectingNoEffects" (lines 213-217)
#[test]
fn allow_expecting_no_effects() {
  let mut test = BehaviorTestKit::new(behavior());
  test.expect_effect(&Effect::NoEffects);
}

// "allowsExpectingNoEffectByType" (lines 219-223)
#[test]
fn allows_expecting_no_effect_by_type() {
  let mut test = BehaviorTestKit::new(behavior());
  test.expect_effect_matching(|effect| matches!(effect, Effect::NoEffects).then_some(()));
}

// "returnEffectsThatHaveTakenPlace" (lines 245-251)
#[test]
fn return_effects_that_have_taken_place() {
  let mut test = BehaviorTestKit::new(behavior());
  assert!(!test.has_effects());
  test.run(Command::SpawnChildrenAnonymous(1));
  assert!(test.has_effects());
}

// "spawnChildrenWithNoProps" (lines 257-267)
#[test]
fn spawn_children_with_no_props() {
  let mut test = BehaviorTestKit::new(behavior());
  test.run(Command::SpawnChildren(2));
  let all_effects = test.retrieve_all_effects();
  assert_eq!(
    vec![
      Effect::Spawned(Spawned::new(child_initial(), "child0")),
      Effect::Spawned(Spawned::new(child_initial(), "child1")),
    ],
    all_effects
  );
}

// "spawnAnonChildrenWithNoProps" (lines 276-286)
#[test]
fn spawn_anon_children_with_no_props() {
  let mut test = BehaviorTestKit::new(behavior());
  test.run(Command::SpawnChildrenAnonymous(2));
  let all_effects = test.retrieve_all_effects();
  assert_eq!(
    vec![
      Effect::SpawnedAnonymous(SpawnedAnonymous::new(child_initial())),
      Effect::SpawnedAnonymous(SpawnedAnonymous::new(child_initial())),
    ],
    all_effects
  );
}

// "recordWatching" (lines 309-317)
#[test]
fn record_watching() {
  let mut test = BehaviorTestKit::new(behavior());
  test.run(Command::SpawnWatchAndUnWatch("name".to_owned()));
  let child = test.child_inbox_named::<Action>("name").actor_ref().to_nothing();
  test.expect_effect_matching(|effect| matches!(effect, Effect::Spawned(_)).then_some(()));
  let watched = test.expect_effect_matching(|effect| match effect {
    | Effect::Watched(other) => Some(other.clone()),
    | _ => None,
  });
  let unwatched = test.expect_effect_matching(|effect| match effect {
    | Effect::Unwatched(other) => Some(other.clone()),
    | _ => None,
  });
  assert_eq!(child, watched);
  assert_eq!(child, unwatched);
}

// "recordWatchWith" (lines 319-330)
#[test]
fn record_watch_with() {
  let mut test = BehaviorTestKit::new(behavior());
  let spawn_and_watch_with_msg = Command::SpawnAndWatchWith("name".to_owned());
  test.run(spawn_and_watch_with_msg.clone());
  let child = test.child_inbox_named::<Action>("name").actor_ref().to_nothing();
  test.expect_effect_matching(|effect| matches!(effect, Effect::Spawned(_)).then_some(()));

  let (other, message) = test.expect_effect_matching(|effect| match effect {
    | Effect::WatchedWith(other, message) => Some((other.clone(), message.clone())),
    | _ => None,
  });
  assert_eq!(child, other);
  assert_eq!(spawn_and_watch_with_msg, message);
}

// "allowRetrievingAndKilling" (lines 332-353)
#[test]
fn allow_retrieving_and_killing() {
  let mut test = BehaviorTestKit::new(behavior());
  let h = TestInbox::<String>::new();

  let mut session_reply =
    test.run_ask::<ActorRef<String>>(|reply_to| Command::SpawnSession(reply_to, h.actor_ref().clone()));
  let session_ref = session_reply.receive_reply();

  let spawned = test.expect_effect_matching(|effect| match effect {
    | Effect::SpawnedAnonymous(spawned) => Some(spawned.clone()),
    | _ => None,
  });
  assert!(spawned.child_ref().is_some_and(|child| *child == session_ref));

  let session = test.child_test_kit(&session_ref);
  session.run("hello".to_owned());
  assert_eq!(vec!["hello".to_owned()], h.receive_all());

  let mut done_reply = test.run_ask(|reply_to| Command::KillSession(session_ref.clone(), reply_to));
  done_reply.expect_reply(());

  test.expect_effect_matching(|effect| matches!(effect, Effect::Stopped(_)).then_some(()));
}
