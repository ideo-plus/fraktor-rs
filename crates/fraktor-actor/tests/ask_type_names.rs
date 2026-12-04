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

//! The nine public types of the ask family, built through their paths under
//! `fraktor_actor::adaptor` as a user builds them, and the names a log shows
//! for them (#931 S10 proposals, item 3).
//!
//! The types are defined in the bundle's adaptor today, so each name starts
//! with `fraktor_actor::adaptor::`. When S10 moves their definitions into the
//! kernel's crate, the import paths stay and the names change to the
//! definition's path; this test then states the new names.

use core::any::type_name;
use core::time::Duration;
use std::sync::Arc;

use fraktor_actor::adaptor::{
  attach_wait_driver, ActorNotFound, AskError, AskFuture, ChannelBoundary, ErrorMessage, ResolveOneFuture, StatusAskError,
  StatusAskFuture, StatusReply, StatusReplyAck,
};
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::actor_system::ActorSystem;
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::timeout::Timeout;

/// The prefix of every name of the ask family's types today.
const DEFINED_UNDER: &str = "fraktor_actor::adaptor::";

fn assert_defined_in_the_adaptor(name: &str) {
  println!("type_name: {name}");
  assert!(name.starts_with(DEFINED_UNDER), "{name} is not defined under the adaptor");
}

#[test]
fn the_nine_types_are_built_through_their_old_paths() {
  let mut system = ActorSystem::new("AskTypeNames", Arc::new(ChannelBoundary::new()));
  attach_wait_driver(&system);
  let silent = system.function_ref("silent", |_: &ActorRef, _: Message| {});

  let ask: AskFuture = silent.ask("question");
  let wait: AskError = ask.try_await_result(Duration::ZERO).expect_err("nobody answers");
  let status_ask: StatusAskFuture = silent.ask_with_status("question", Timeout::new(Duration::from_millis(1)));
  let status_failure: StatusAskError =
    status_ask.try_await_result(Duration::from_secs(1)).expect_err("nobody answers");
  let reply: StatusReply = StatusReply::error_message("refused");
  let error: &ErrorMessage = reply.get_error().and_then(|error| error.downcast_ref()).expect("an error message");
  let ack: StatusReplyAck = StatusReplyAck;
  let missing = silent.path().root().with_child("user").with_child("missing");
  let resolve: ResolveOneFuture =
    system.actor_selection(&missing).resolve_one(Timeout::new(Duration::from_millis(50)));
  let not_found: ActorNotFound = resolve.try_await_result(Duration::from_secs(1)).expect_err("nothing is there");

  assert!(matches!(wait, AskError::WaitTimedOut));
  assert!(matches!(status_failure, StatusAskError::Ask(_)));
  assert_eq!(error.to_string(), "refused");
  assert_eq!(not_found.path().to_string(), missing.to_string());
  for name in [
    type_name::<AskFuture>(),
    type_name::<AskError>(),
    type_name::<StatusAskFuture>(),
    type_name::<StatusAskError>(),
    type_name::<StatusReply>(),
    core::any::type_name_of_val(&ack),
    type_name::<ErrorMessage>(),
    type_name::<ResolveOneFuture>(),
    type_name::<ActorNotFound>(),
  ] {
    assert_defined_in_the_adaptor(name);
  }
}

#[test]
fn a_status_reply_payload_is_reported_under_its_definition() {
  let reported = Message::new(StatusReply::ack()).payload_type_name();
  println!("payload_type_name: {reported}");
  assert_eq!(reported, type_name::<StatusReply>());
  assert_defined_in_the_adaptor(reported);

  let reported = Message::new(StatusReplyAck).payload_type_name();
  println!("payload_type_name: {reported}");
  assert_eq!(reported, type_name::<StatusReplyAck>());
}

#[test]
fn a_dead_letter_names_a_status_reply_under_its_definition() {
  use core::num::NonZeroU32;

  use fraktor_actor::kernel::actor::{DeadLetterLogLimit, DeadLetterSettings, PoisonPill, Terminated};
  use fraktor_testkit::event_filter::EventFilter;
  use fraktor_testkit::fraktorspec::FraktorSpec;
  use fraktor_testkit::test_actors::echo_actor_props;

  let mut spec = FraktorSpec::new("AskTypeDeadLetter");
  let limit = DeadLetterLogLimit::Count(NonZeroU32::new(10).expect("10 is not zero"));
  spec.system_mut().start_dead_letter_listener(DeadLetterSettings::new(limit, None));
  let test_actor = spec.test_actor();
  let dead_actor = spec.system_mut().actor_of(echo_actor_props());
  spec.test_kit_mut().watch(&dead_actor);
  dead_actor.tell(PoisonPill, test_actor.clone());
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &dead_actor);

  let payload = type_name::<StatusReply>();
  let expected =
    format!("Message [{payload}] from {test_actor} to {dead_actor} was not delivered. [1] dead letters encountered");
  println!("dead letter: {expected}");
  let system = spec.system_mut();
  EventFilter::info().start(&expected).with_occurrences(1).intercept(system, || {
    dead_actor.tell(StatusReply::ack(), test_actor.clone());
  });
}
