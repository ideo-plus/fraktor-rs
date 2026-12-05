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

//! Negative controls of the effects the stubbed context records (#1333): an
//! expectation of another effect, or of an equal-looking behavior that is not
//! the same one, fails, and the context refuses what Pekko's refuses.

use std::{
  convert::Infallible,
  panic::{self, AssertUnwindSafe},
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_testkit_typed::behavior_test_kit::{BehaviorTestKit, Effect, Spawned, TestInbox};

#[derive(Clone, Debug, PartialEq)]
enum Command {
  Spawn(String),
  Stop(ActorRef<Infallible>),
}

fn parent(child: Behavior<Infallible>) -> Behavior<Command> {
  Behaviors::receive(move |context, command: Command| {
    match command {
      | Command::Spawn(name) => {
        context.spawn(child.clone(), &name);
      },
      | Command::Stop(other) => context.stop(&other),
    }
    Behaviors::same()
  })
}

fn child() -> Behavior<Infallible> {
  Behaviors::receive(|_, message: Infallible| match message {})
}

fn fails(action: impl FnOnce()) -> bool {
  panic::catch_unwind(AssertUnwindSafe(action)).is_err()
}

#[test]
fn expecting_a_child_of_another_name_fails() {
  let child = child();
  let mut testkit = BehaviorTestKit::new(parent(child.clone()));
  testkit.run(Command::Spawn("child0".to_owned()));
  assert!(fails(|| testkit.expect_effect(&Effect::Spawned(Spawned::new(child, "child1")))));
}

#[test]
fn expecting_another_instance_of_an_equal_looking_behavior_fails() {
  let mut testkit = BehaviorTestKit::new(parent(child()));
  testkit.run(Command::Spawn("child0".to_owned()));
  assert!(fails(|| testkit.expect_effect(&Effect::Spawned(Spawned::new(child(), "child0")))));
}

#[test]
fn expecting_no_effects_after_a_spawn_fails() {
  let mut testkit = BehaviorTestKit::new(parent(child()));
  testkit.run(Command::Spawn("child0".to_owned()));
  assert!(fails(|| testkit.expect_effect(&Effect::NoEffects)));
}

#[test]
fn spawning_a_taken_name_fails_the_behavior() {
  let mut testkit = BehaviorTestKit::new(parent(child()));
  testkit.run(Command::Spawn("child0".to_owned()));
  assert!(fails(|| testkit.run(Command::Spawn("child0".to_owned()))));
}

#[test]
fn stopping_an_actor_that_is_not_a_child_records_the_stop_and_fails_the_behavior() {
  let mut testkit = BehaviorTestKit::new(parent(child()));
  let other = TestInbox::<Infallible>::named("other");
  assert!(fails(|| testkit.run(Command::Stop(other.actor_ref().clone()))));
  testkit.expect_effect(&Effect::Stopped("other".to_owned()));
}

#[test]
fn reading_a_child_with_another_message_type_fails() {
  let mut testkit = BehaviorTestKit::new(parent(child()));
  testkit.run(Command::Spawn("child0".to_owned()));
  assert!(fails(|| {
    testkit.child_inbox_named::<String>("child0");
  }));
}

#[test]
fn anonymous_children_are_named_as_pekko_names_them() {
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(|context, count: usize| {
    for _ in 0..count {
      context.spawn_anonymous(child());
    }
    Behaviors::same()
  }));
  testkit.run(65);
  let names: Vec<String> = testkit
    .retrieve_all_effects()
    .into_iter()
    .filter_map(|effect| match effect {
      | Effect::SpawnedAnonymous(spawned) => spawned.child_ref().map(|child| child.path().name().to_owned()),
      | _ => None,
    })
    .collect();
  assert_eq!(names.first().map(String::as_str), Some("$a"));
  assert_eq!(names.get(1).map(String::as_str), Some("$b"));
  assert_eq!(names.get(63).map(String::as_str), Some("$~"));
  assert_eq!(names.get(64).map(String::as_str), Some("$ab"));
}
