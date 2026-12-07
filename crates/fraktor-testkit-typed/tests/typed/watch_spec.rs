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

//! Ported from Pekko's `WatchSpec` (v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala`).
//!
//! The original wraps each watcher in `Behaviors.supervise(..)
//! .onFailure[Throwable](SupervisorStrategy.stop)`, which is what a typed
//! parent does to a failing child anyway; the port spawns the watcher as it
//! is, and the test kit's guardian stops it when it fails.
//!
//! `CustomTerminationMessage` and `CustomTerminationMessage2` are two values
//! of one enum here, so a second `watch_with` that compared the messages by
//! type alone would take them for the same message (#1468); Pekko compares
//! them with `!=` (`DeathWatch.scala:126-131`).
//!
//! The three "fail when" cases check that the watcher stops, as the
//! original's `expectStopped()` does. The original also expects the
//! `IllegalStateException` in the log through `LoggingTestKit`, which waits
//! for #1395; the classic `watch_with_redefinition_test.rs` of
//! `fraktor-actor` checks the text on the same kernel path.
//!
//! The other three cases wait for supervision (#1397) and `LoggingTestKit`
//! (#1395): the two that expect `ChildFailed` and the DeathPact case.

use core::convert::Infallible;

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

const SYSTEM_NAME: &str = "WatchSpec";

#[derive(Clone, Copy, Debug, PartialEq)]
struct Stop;

fn terminator_behavior() -> Behavior<Stop> {
  Behaviors::receive(|_, Stop| Behaviors::stopped())
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum CustomTerminationMessage {
  CustomTerminationMessage,
  CustomTerminationMessage2,
}

#[derive(Clone, Debug, PartialEq)]
enum Message {
  Custom(CustomTerminationMessage),
  StartWatching(ActorRef<Stop>),
  StartWatchingWith(ActorRef<Stop>, CustomTerminationMessage),
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Done;

/// The original's `WatchSetup`, with `receivedTerminationSignal` as a probe.
struct WatchSetup {
  kit: ActorTestKit,
  terminator: ActorRef<Stop>,
  watch_probe: TestProbe<Done>,
  received_termination_signal: TestProbe<ActorRef<Infallible>>,
  watcher: ActorRef<ActorRef<Stop>>,
}

impl WatchSetup {
  fn new() -> Self {
    let kit = ActorTestKit::new(SYSTEM_NAME);
    let terminator = kit.spawn(terminator_behavior());
    let watch_probe = kit.create_test_probe::<Done>();
    let received_termination_signal = kit.create_test_probe::<ActorRef<Infallible>>();
    let done = watch_probe.actor_ref().clone();
    let signalled = received_termination_signal.actor_ref().clone();
    let watcher = kit.spawn(Behaviors::receive_with_signal(
      move |context, watchee: ActorRef<Stop>| {
        context.watch(&watchee);
        done.tell(Done);
        Behaviors::same()
      },
      move |_, signal| match signal {
        | Signal::Terminated(terminated) => {
          signalled.tell(terminated.actor_ref().clone());
          Behaviors::stopped()
        },
        | _ => Behaviors::unhandled(),
      },
    ));
    Self { kit, terminator, watch_probe, received_termination_signal, watcher }
  }
}

/// The original's `WatchWithSetup`, with `receivedTerminationSignal` as a
/// probe.
struct WatchWithSetup {
  kit: ActorTestKit,
  terminator: ActorRef<Stop>,
  watch_probe: TestProbe<Done>,
  received_termination_signal: TestProbe<Message>,
  watcher: ActorRef<Message>,
}

impl WatchWithSetup {
  fn new() -> Self {
    let kit = ActorTestKit::new(SYSTEM_NAME);
    let terminator = kit.spawn(terminator_behavior());
    let watch_probe = kit.create_test_probe::<Done>();
    let received_termination_signal = kit.create_test_probe::<Message>();
    let done = watch_probe.actor_ref().clone();
    let signalled = received_termination_signal.actor_ref().clone();
    let watcher = kit.spawn(Behaviors::receive(move |context, message: Message| match message {
      | Message::StartWatchingWith(watchee, message) => {
        context.watch_with(&watchee, Message::Custom(message));
        done.tell(Done);
        Behaviors::same()
      },
      | message => {
        signalled.tell(message);
        Behaviors::stopped()
      },
    }));
    Self { kit, terminator, watch_probe, received_termination_signal, watcher }
  }
}

/// The watcher of the "redefinition" cases: it unwatches before each
/// `watch_with`, and `with_watch` adds the plain `StartWatching` of "allow
/// watch message definition after watch using unwatch".
fn unwatching_watcher(kit: &ActorTestKit, done: ActorRef<Done>, signalled: ActorRef<Message>) -> ActorRef<Message> {
  kit.spawn(Behaviors::receive(move |context, message: Message| match message {
    | Message::StartWatching(watchee) => {
      context.watch(&watchee);
      Behaviors::same()
    },
    | Message::StartWatchingWith(watchee, message) => {
      context.unwatch(&watchee);
      context.watch_with(&watchee, Message::Custom(message));
      done.tell(Done);
      Behaviors::same()
    },
    | message => {
      signalled.tell(message);
      Behaviors::stopped()
    },
  }))
}

/// The original's `ErrorTestSetup`.
struct ErrorTestSetup {
  kit: ActorTestKit,
  terminator: ActorRef<Stop>,
  watcher: ActorRef<Message>,
  stop_probe: TestProbe<Done>,
}

impl ErrorTestSetup {
  fn new() -> Self {
    let kit = ActorTestKit::new(SYSTEM_NAME);
    let terminator = kit.spawn(terminator_behavior());
    let stop_probe = kit.create_test_probe::<Done>();
    let watcher = kit.spawn(Behaviors::receive_with_signal(
      |context, message: Message| match message {
        | Message::StartWatchingWith(watchee, message) => {
          context.watch_with(&watchee, Message::Custom(message));
          Behaviors::same()
        },
        | Message::StartWatching(watchee) => {
          context.watch(&watchee);
          Behaviors::same()
        },
        | Message::Custom(_) => Behaviors::stopped(),
      },
      |_, signal| match signal {
        | Signal::PostStop => Behaviors::stopped(),
        | _ => Behaviors::unhandled(),
      },
    ));
    Self { kit, terminator, watcher, stop_probe }
  }

  fn expect_stopped(&self) {
    self.stop_probe.expect_terminated(&self.watcher);
  }
}

use CustomTerminationMessage::{CustomTerminationMessage as Custom1, CustomTerminationMessage2 as Custom2};

// "get notified of graceful actor termination"
#[test]
fn get_notified_of_graceful_actor_termination() {
  let setup = WatchSetup::new();
  setup.watcher.tell(setup.terminator.clone());
  setup.watch_probe.expect_message(&Done);
  setup.terminator.tell(Stop);
  let termination = setup.received_termination_signal.receive_message();
  assert_eq!(termination, setup.terminator);
  drop(setup.kit);
}

// "allow idempotent invocations of watch"
#[test]
fn allow_idempotent_invocations_of_watch() {
  let setup = WatchSetup::new();
  setup.watcher.tell(setup.terminator.clone());
  setup.watch_probe.expect_message(&Done);
  // shouldn't fail when watched twice
  setup.watcher.tell(setup.terminator.clone());
  setup.watch_probe.expect_message(&Done);
  setup.terminator.tell(Stop);
  let termination = setup.received_termination_signal.receive_message();
  assert_eq!(termination, setup.terminator);
  drop(setup.kit);
}

// "get notified of actor termination with a custom message"
#[test]
fn get_notified_of_actor_termination_with_a_custom_message() {
  let setup = WatchWithSetup::new();
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.watch_probe.expect_message(&Done);
  setup.terminator.tell(Stop);
  setup.received_termination_signal.expect_message(&Message::Custom(Custom1));
  drop(setup.kit);
}

// "allow idempotent invocations of watchWith with matching msgs"
#[test]
fn allow_idempotent_invocations_of_watch_with_with_matching_msgs() {
  let setup = WatchWithSetup::new();
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.watch_probe.expect_message(&Done);
  // shouldn't fail when watchWith'd twice
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.watch_probe.expect_message(&Done);
  setup.terminator.tell(Stop);
  setup.received_termination_signal.expect_message(&Message::Custom(Custom1));
  drop(setup.kit);
}

// "allow watch message definition after watch using unwatch"
#[test]
fn allow_watch_message_definition_after_watch_using_unwatch() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let terminator = kit.spawn(terminator_behavior());
  let received_termination_signal = kit.create_test_probe::<Message>();
  let watch_probe = kit.create_test_probe::<Done>();
  let watcher =
    unwatching_watcher(&kit, watch_probe.actor_ref().clone(), received_termination_signal.actor_ref().clone());

  watcher.tell(Message::StartWatching(terminator.clone()));
  watcher.tell(Message::StartWatchingWith(terminator.clone(), Custom1));
  watch_probe.expect_message(&Done);
  terminator.tell(Stop);
  received_termination_signal.expect_message(&Message::Custom(Custom1));
}

// "allow watch message redefinition using unwatch"
#[test]
fn allow_watch_message_redefinition_using_unwatch() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let terminator = kit.spawn(terminator_behavior());
  let received_termination_signal = kit.create_test_probe::<Message>();
  let watch_probe = kit.create_test_probe::<Done>();
  let watcher =
    unwatching_watcher(&kit, watch_probe.actor_ref().clone(), received_termination_signal.actor_ref().clone());

  watcher.tell(Message::StartWatchingWith(terminator.clone(), Custom1));
  watcher.tell(Message::StartWatchingWith(terminator.clone(), Custom2));
  watch_probe.expect_message(&Done);
  watch_probe.expect_message(&Done);
  terminator.tell(Stop);
  received_termination_signal.expect_message(&Message::Custom(Custom2));
}

// "fail when watch is used after watchWith on same subject"
#[test]
fn fail_when_watch_is_used_after_watch_with_on_same_subject() {
  let setup = ErrorTestSetup::new();
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.watcher.tell(Message::StartWatching(setup.terminator.clone()));
  // supervisor should have stopped the actor
  setup.expect_stopped();
  drop(setup.kit);
}

// "fail when watchWitch is used after watchWith with different termination
// message"
#[test]
fn fail_when_watch_with_is_used_after_watch_with_with_different_termination_message() {
  let setup = ErrorTestSetup::new();
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom2));
  // supervisor should have stopped the actor
  setup.expect_stopped();
  drop(setup.kit);
}

// "fail when watchWith is used after watch on same subject"
#[test]
fn fail_when_watch_with_is_used_after_watch_on_same_subject() {
  let setup = ErrorTestSetup::new();
  setup.watcher.tell(Message::StartWatching(setup.terminator.clone()));
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  // supervisor should have stopped the actor
  setup.expect_stopped();
  drop(setup.kit);
}
