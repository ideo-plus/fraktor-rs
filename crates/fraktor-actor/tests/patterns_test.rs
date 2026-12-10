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

//! Port of the `askWithReplyTo` cases of Pekko v2.0.0
//! `actor-tests/src/test/java/org/apache/pekko/pattern/PatternsTest.java`
//! (L128-217).
//!
//! The Java API's `CompletionStage`, `long timeoutMillis`, `Duration` and
//! `Timeout` overloads of `Patterns.askWithReplyTo` are one Rust API,
//! [`ActorRef::ask_with_reply_to`] with a [`Timeout`], so each case runs it
//! with the original's three seconds. `get(3, SECONDS)` and `Await.result`
//! are `try_await_result`.

use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskFuture;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const THREE_SECONDS: Duration = Duration::from_secs(3);
const EXPECTED: &str = "hello";

// Original: `ExplicitAskTestActor.Message(text, replyTo)`
struct ExplicitMessage {
  text: &'static str,
  reply_to: ActorRef,
}

// Original: `ExplicitAskTestActor`, which answers `message.replyTo.tell(message.text, getSelf())`.
struct ExplicitAskTestActor;

impl Actor for ExplicitAskTestActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(request) = message.downcast_ref::<ExplicitMessage>() {
      request.reply_to.tell(request.text, context.self_ref());
    };
    Ok(())
  }
}

fn explicit_message(reply_to: ActorRef) -> ExplicitMessage {
  ExplicitMessage { text: EXPECTED, reply_to }
}

fn echo(spec: &mut FraktorSpec) -> ActorRef {
  spec.system_mut().actor_of(Props::new(|| ExplicitAskTestActor))
}

fn ask_echo(spec: &mut FraktorSpec) -> AskFuture {
  let timeout = spec.test_kit_settings().dilated(THREE_SECONDS);
  echo(spec).ask_with_reply_to(explicit_message, Timeout::new(timeout))
}

fn ask_echo_selection(spec: &mut FraktorSpec) -> AskFuture {
  let echo = echo(spec);
  let selection = spec.system().actor_selection(&echo.path());
  let timeout = spec.test_kit_settings().dilated(THREE_SECONDS);
  selection.ask_with_reply_to(explicit_message, Timeout::new(timeout))
}

fn assert_answers_expected(future: &AskFuture) {
  let timeout = TestTimeFactor::from_env().dilated(THREE_SECONDS);
  let actual = future.try_await_result(timeout).expect("the echo answers the reply address");
  assert_eq!(actual.downcast_ref::<&str>(), Some(&EXPECTED));
}

// L129 `testCSAskWithReplyToTimeout`
#[test]
fn test_cs_ask_with_reply_to_timeout() {
  let mut spec = FraktorSpec::new("JavaAPI");
  assert_answers_expected(&ask_echo(&mut spec));
  spec.terminate();
}

// L145 `testCSAskWithReplyToTimeoutMillis`
#[test]
fn test_cs_ask_with_reply_to_timeout_millis() {
  let mut spec = FraktorSpec::new("JavaAPI");
  assert_answers_expected(&ask_echo(&mut spec));
  spec.terminate();
}

// L161 `testCSAskSelectionWithReplyToTimeoutMillis`
#[test]
fn test_cs_ask_selection_with_reply_to_timeout_millis() {
  let mut spec = FraktorSpec::new("JavaAPI");
  assert_answers_expected(&ask_echo_selection(&mut spec));
  spec.terminate();
}

// L178 `testAskWithReplyToTimeoutMillis`
#[test]
fn test_ask_with_reply_to_timeout_millis() {
  let mut spec = FraktorSpec::new("JavaAPI");
  assert_answers_expected(&ask_echo(&mut spec));
  spec.terminate();
}

// L191 `testAskSelectionWithReplyToTimeoutMillis`
#[test]
fn test_ask_selection_with_reply_to_timeout_millis() {
  let mut spec = FraktorSpec::new("JavaAPI");
  assert_answers_expected(&ask_echo_selection(&mut spec));
  spec.terminate();
}

// L205 `testAskWithReplyToTimeout`
#[test]
fn test_ask_with_reply_to_timeout() {
  let mut spec = FraktorSpec::new("JavaAPI");
  assert_answers_expected(&ask_echo(&mut spec));
  spec.terminate();
}
