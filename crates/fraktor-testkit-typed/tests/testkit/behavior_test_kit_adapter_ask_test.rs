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

//! Contract tests for `ActorContext::spawn_message_adapter`,
//! `message_adapter`, and `ask` in `BehaviorTestKit` (#1334).

use std::{
  panic::{self, AssertUnwindSafe},
  time::Duration,
};

use fraktor_actor_kernel::kernel::routing::TimeoutException;
use fraktor_actor_typed::{actor_ref::ActorRef, behavior::Behaviors};
use fraktor_testkit_typed::behavior_test_kit::{AskInitiated, BehaviorTestKit, Effect, TestInbox};

#[derive(Clone, Debug, PartialEq)]
struct Ping(ActorRef<String>);

#[test]
fn ask_rejects_zero_timeout() {
  let target = TestInbox::<Ping>::new();
  let target_ref = target.actor_ref().clone();
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(move |context, (): ()| {
    context.ask(&target_ref, Duration::ZERO, Ping, |res: Result<String, TimeoutException>| match res {
      | Ok(_) | Err(_) => (),
    });
    Behaviors::same()
  }));

  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    testkit.run(());
  }));
  assert!(outcome.is_err());
  assert!(!target.has_messages());
}

#[test]
fn expected_ask_initiated_rejects_completion_and_timeout() {
  let target = TestInbox::<Ping>::new();
  let expected = AskInitiated::<String>::expected::<Ping, String>(target.actor_ref(), Duration::from_secs(1));
  let mut testkit = BehaviorTestKit::new(Behaviors::ignore::<String>());

  assert!(panic::catch_unwind(AssertUnwindSafe(|| expected.respond_with(&mut testkit, "ok".to_owned()))).is_err());
  assert!(panic::catch_unwind(AssertUnwindSafe(|| expected.timeout(&mut testkit))).is_err());
}

#[test]
fn message_adapter_replaces_previous_registration_for_same_type() {
  let reply_to = TestInbox::<ActorRef<u32>>::new();
  let reply_ref = reply_to.actor_ref().clone();
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(move |context, msg: String| {
    if msg == "register1" {
      let adapter = context.message_adapter(|n: u32| format!("first:{n}"));
      reply_ref.tell(adapter);
    } else if msg == "register2" {
      let adapter = context.message_adapter(|n: u32| format!("second:{n}"));
      reply_ref.tell(adapter);
    } else {
      context.log().info(&msg);
    }
    Behaviors::same()
  }));

  testkit.run("register1".to_owned());
  let adapter1 = reply_to.receive_message();
  testkit.run("register2".to_owned());
  let adapter2 = reply_to.receive_message();
  assert_eq!(adapter1, adapter2);

  adapter1.tell(7);
  testkit.run_one();
  assert_eq!(testkit.log_entries().len(), 1);
  assert_eq!(testkit.log_entries()[0].message(), "second:7");
}

#[test]
fn spawn_message_adapter_delivers_adapted_message_to_self_inbox() {
  let reply_to = TestInbox::<ActorRef<u32>>::new();
  let reply_ref = reply_to.actor_ref().clone();
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(move |context, msg: String| {
    if msg == "spawn" {
      let adapter = context.spawn_message_adapter_named(|n: u32| format!("adapted:{n}"), "num");
      reply_ref.tell(adapter);
    } else {
      context.log().info(&msg);
    }
    Behaviors::same()
  }));

  testkit.run("spawn".to_owned());
  let adapter = reply_to.receive_message();
  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::SpawnedAdapter(spawned) => Some(spawned.clone()),
    | _ => None,
  });
  assert_eq!(effect.name(), "num");
  assert!(effect.adapter_ref().is_some());

  adapter.tell(42);
  assert!(testkit.self_inbox().has_messages());
  testkit.run_one();
  assert_eq!(testkit.log_entries().len(), 1);
  assert_eq!(testkit.log_entries()[0].message(), "adapted:42");
}

/// Adapters a child makes while it starts (in `setup`) send to the child's own
/// inbox, which its test kit reads after the start: Pekko's adapters send to the
/// context's `self` (`ActorContextImpl.scala:316-333`).
#[test]
fn adapters_a_child_makes_while_it_starts_reach_the_childs_inbox() {
  let reply_to = TestInbox::<(ActorRef<u32>, ActorRef<u8>)>::new();
  let reply_ref = reply_to.actor_ref().clone();
  let mut testkit = BehaviorTestKit::new(Behaviors::receive(move |context, _msg: String| {
    let reply_ref = reply_ref.clone();
    context.spawn(
      Behaviors::setup(move |context| {
        let spawned = context.spawn_message_adapter(|n: u32| format!("spawned:{n}"));
        let registered = context.message_adapter(|n: u8| format!("registered:{n}"));
        reply_ref.tell((spawned, registered));
        Behaviors::receive(|context, msg: String| {
          context.log().info(&msg);
          Behaviors::same()
        })
      }),
      "child",
    );
    Behaviors::same()
  }));

  testkit.run("spawn".to_owned());
  let child = testkit.child_inbox_named::<String>("child").actor_ref().clone();
  let (spawned, registered) = reply_to.receive_message();
  spawned.tell(1);
  registered.tell(2);

  let child_kit = testkit.child_test_kit(&child);
  child_kit.run_one();
  child_kit.run_one();
  let logged: Vec<String> = child_kit.log_entries().iter().map(|entry| entry.message().to_owned()).collect();
  assert_eq!(logged, ["spawned:1", "registered:2"]);
}
