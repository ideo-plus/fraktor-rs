// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0
//! `actor-typed-tests/.../actor/typed/internal/ActorSystemSpec.scala`.
//!
//! Seven of the 12 cases are ported here (L74, L92, L103, L126, L141, L172,
//! L180). The remaining five stay unported: L137 (`pending` in Pekko), L147
//! (`uptime`), L155 (`threadFactory`), L165 (`executionContext`), and L187
//! (`MailboxSelector` for the user guardian).

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::InvalidMessageException;
use fraktor_actor_kernel::kernel::address::Address;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  system::ActorSystem,
};
use fraktor_testkit_typed::test_probe::TestProbe;

const SUITE: &str = "adapter";

struct Probe {
  message: String,
  reply_to: ActorRef<String>,
}

fn new_system<T: Send + 'static>(name: &str, behavior: Behavior<T>) -> ActorSystem<T> {
  ActorSystem::new(behavior, &format!("{SUITE}-{name}"), Arc::new(ChannelBoundary::new()))
}

// internal/ActorSystemSpec.scala L74-89:
// "start the guardian actor and terminate when it terminates"
#[test]
fn starts_the_guardian_actor_and_terminates_when_it_terminates() {
  let sys = new_system(
    "a",
    Behaviors::receive_message(|p: Probe| {
      p.reply_to.tell(p.message);
      Behaviors::stopped()
    }),
  );
  let probe = TestProbe::<String>::new(&sys);

  sys.tell(Probe { message: String::from("hello"), reply_to: probe.actor_ref().clone() });
  sys.classic().downgrade().run_until_idle();

  assert_eq!(probe.receive_message(), "hello");
  assert!(
    matches!(sys.when_terminated().result(), Some(Ok(_))),
    "system must terminate normally when its guardian stops"
  );
}

// internal/ActorSystemSpec.scala L92-101:
// "shutdown if guardian shuts down immediately"
#[test]
fn shuts_down_if_guardian_shuts_down_immediately() {
  let sys = new_system("shutdown", Behaviors::receive_message(|_: ()| Behaviors::stopped()));

  sys.tell(());
  sys.classic().downgrade().run_until_idle();

  assert!(
    matches!(sys.when_terminated().result(), Some(Ok(_))),
    "system must terminate normally when guardian stops immediately"
  );
}

// internal/ActorSystemSpec.scala L103-124:
// "terminate the guardian actor"
#[test]
fn terminates_the_guardian_actor() {
  let log: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
  let setup_log = Arc::clone(&log);
  let mut sys = new_system(
    "terminate",
    Behaviors::setup::<(), _>(move |_| {
      setup_log.lock().expect("lock log").push("started");
      let stop_log = Arc::clone(&setup_log);
      Behaviors::receive_signal(move |_, signal| {
        if matches!(signal, Signal::PostStop) {
          stop_log.lock().expect("lock log").push("done");
        }
        Behaviors::same()
      })
    }),
  );

  sys.classic().downgrade().run_until_idle();
  assert_eq!(*log.lock().expect("lock log"), vec!["started"]);

  let terminated = sys.terminate();
  sys.classic().downgrade().run_until_idle();
  assert!(matches!(terminated.result(), Some(Ok(_))), "system must complete termination normally");
  assert_eq!(*log.lock().expect("lock log"), vec!["started", "done"]);
}

// internal/ActorSystemSpec.scala L126-135:
// "be able to terminate immediately"
#[test]
fn terminates_immediately() {
  let mut sys = new_system("terminate", Behaviors::receive_message(|_: Probe| Behaviors::unhandled()));

  let terminated = sys.terminate();
  sys.classic().downgrade().run_until_idle();
  assert!(matches!(terminated.result(), Some(Ok(_))), "system must be able to terminate immediately and normally");
}

// internal/ActorSystemSpec.scala L141-145:
// "have a name"
#[test]
fn has_a_name() {
  let mut sys = new_system("name", Behaviors::empty::<String>());
  assert_eq!(sys.name(), "adapter-name");
  let _termination = sys.terminate();
  sys.classic().downgrade().run_until_idle();
}

// internal/ActorSystemSpec.scala L172-178:
// "not allow null messages"
//
// Pekko's `sys ! null` throws before delivery. A Rust message cannot be null,
// so the port sends `None` through `try_tell`, which refuses it with the same
// exception.
#[test]
fn does_not_allow_null_messages() {
  let mut sys = new_system("null-messages", Behaviors::empty::<String>());
  let error = sys.try_tell(None).expect_err("a None message is refused");
  assert_eq!(error, InvalidMessageException::null_message());
  assert_eq!(error.to_string(), "[null] is not an allowed message");
  let _termination = sys.terminate();
  sys.classic().downgrade().run_until_idle();
}

// internal/ActorSystemSpec.scala L180-184:
// "return default address "
#[test]
fn returns_default_address() {
  let mut sys = new_system("address", Behaviors::empty::<String>());
  assert_eq!(sys.path().root().address(), &Address::new("pekko", "adapter-address"));
  let _termination = sys.terminate();
  sys.classic().downgrade().run_until_idle();
}
