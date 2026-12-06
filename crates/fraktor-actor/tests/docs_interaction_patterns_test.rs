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

//! The code examples of the book chapter `docs/book/src/typed/interaction-patterns.md`.
//!
//! The book takes the code between the `ANCHOR` comments with mdBook's
//! `{{#include}}`, so an example that stops compiling or behaving as the
//! chapter says fails here. The examples are adapted from Pekko v2.0.0
//! `actor-typed-tests/.../docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//! (`#actor-ask`, `#standalone-ask`, `#standalone-ask-fail-future`). fraktor has
//! no typed `ask` yet, so they use the classic `ActorRef::ask_with_timeout`.
//! This file is not a port of that spec; its ledger node stays unported.

use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Status};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::timeout::Timeout;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

// ANCHOR: actor_ask
/// The question Dave asks Hal.
struct OpenThePodBayDoorsPlease;

/// Hal's answer.
#[derive(Clone)]
struct Response(String);

/// Answers every question to the sender of the question.
struct Hal;

impl Actor for Hal {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<OpenThePodBayDoorsPlease>().is_some() {
      context.sender().tell(Response("I'm sorry, Dave. I'm afraid I can't do that.".to_string()), context.self_ref());
    }
  }
}

/// Asks Hal once it starts and tells `listener` what came of it.
struct Dave {
  hal: ActorRef,
  listener: ActorRef,
}

impl Actor for Dave {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    // Asking someone requires a timeout. If the timeout hits without a
    // response, the ask fails.
    let timeout = Timeout::new(Duration::from_secs(3));
    // The answer comes back to this actor as an ordinary message.
    self.hal.ask_with_timeout(OpenThePodBayDoorsPlease, timeout).pipe_to(context.self_ref());
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    let outcome = if let Some(Response(text)) = message.downcast_ref::<Response>() {
      text.clone()
    } else if message.downcast_ref::<Status>().is_some_and(Status::is_failure) {
      "Request failed".to_string()
    } else {
      return;
    };
    self.listener.tell(outcome, context.self_ref());
  }
}
// ANCHOR_END: actor_ask

// ANCHOR: standalone_ask_protocol
/// Asks the cookie fabric for `count` cookies.
struct GiveMeCookies {
  count: u32,
}

/// What the cookie fabric answers.
#[derive(Clone, Debug, PartialEq)]
enum Reply {
  Cookies(u32),
  InvalidRequest(String),
}

/// Hands out fewer than five cookies at a time.
struct CookieFabric;

impl Actor for CookieFabric {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(GiveMeCookies { count }) = message.downcast_ref::<GiveMeCookies>() {
      let reply =
        if *count >= 5 { Reply::InvalidRequest("Too many cookies.".to_string()) } else { Reply::Cookies(*count) };
      context.sender().tell(reply, context.self_ref());
    }
  }
}
// ANCHOR_END: standalone_ask_protocol

// ANCHOR: standalone_ask
/// Asks `cookie_fabric` for `count` cookies from outside the actor system and
/// describes the outcome.
fn order_cookies(cookie_fabric: &ActorRef, count: u32) -> String {
  // Asking someone requires a timeout. If the timeout hits without a
  // response, the ask fails with `AskError::AskTimedOut`.
  let timeout = Timeout::new(Duration::from_secs(3));
  let result = cookie_fabric.ask_with_timeout(GiveMeCookies { count }, timeout);

  match result.try_await_result(timeout.duration()) {
    | Ok(reply) => match reply.downcast_ref::<Reply>() {
      | Some(Reply::Cookies(count)) => format!("Yay, {count} cookies!"),
      | Some(Reply::InvalidRequest(reason)) => format!("No cookies for me. {reason}"),
      | None => "Unexpected reply".to_string(),
    },
    | Err(error) => format!("Boo! didn't get cookies: {error}"),
  }
}
// ANCHOR_END: standalone_ask

// ANCHOR: standalone_ask_fail_future
/// Why no cookies came.
#[derive(Debug)]
enum CookieError {
  /// The fabric refused the request.
  Invalid(String),
  /// The ask itself failed.
  Ask(AskError),
}

/// Asks for cookies and treats an `InvalidRequest` reply as a failure.
fn cookies(cookie_fabric: &ActorRef, count: u32) -> Result<u32, CookieError> {
  let timeout = Timeout::new(Duration::from_secs(3));
  let reply = cookie_fabric
    .ask_with_timeout(GiveMeCookies { count }, timeout)
    .try_await_result(timeout.duration())
    .map_err(CookieError::Ask)?;
  match reply.downcast_ref::<Reply>() {
    | Some(Reply::Cookies(count)) => Ok(*count),
    | Some(Reply::InvalidRequest(reason)) => Err(CookieError::Invalid(reason.clone())),
    | None => Err(CookieError::Invalid("unexpected reply".to_string())),
  }
}
// ANCHOR_END: standalone_ask_fail_future

#[test]
fn dave_receives_hals_response_through_ask_and_pipe_to() {
  let mut spec = FraktorSpec::new("InteractionPatternsActorAsk");
  let mut listener = TestProbe::new(spec.system_mut());
  let hal = spec.system_mut().actor_of(Props::new(|| Hal));
  let listener_ref = listener.ref_handle();
  spec.system_mut().actor_of(Props::new(move || Dave { hal: hal.clone(), listener: listener_ref.clone() }));

  assert_eq!(listener.expect_msg_type::<String>(), "I'm sorry, Dave. I'm afraid I can't do that.");
  spec.terminate();
}

#[test]
fn order_cookies_describes_the_reply() {
  let mut spec = FraktorSpec::new("InteractionPatternsStandaloneAsk");
  let cookie_fabric = spec.system_mut().actor_of(Props::new(|| CookieFabric));

  assert_eq!(order_cookies(&cookie_fabric, 3), "Yay, 3 cookies!");
  assert_eq!(order_cookies(&cookie_fabric, 5), "No cookies for me. Too many cookies.");
  spec.terminate();
}

#[test]
fn cookies_fails_on_an_invalid_request() {
  let mut spec = FraktorSpec::new("InteractionPatternsStandaloneAskFail");
  let cookie_fabric = spec.system_mut().actor_of(Props::new(|| CookieFabric));

  assert_eq!(cookies(&cookie_fabric, 3).expect("three cookies"), 3);
  match cookies(&cookie_fabric, 5) {
    | Err(CookieError::Invalid(reason)) => assert_eq!(reason, "Too many cookies."),
    | other => panic!("expected an invalid request, got {other:?}"),
  }
  let nobody = spec.system().dead_letters();
  assert!(matches!(cookies(&nobody, 3), Err(CookieError::Ask(AskError::AskTimedOut(_)))));
  spec.terminate();
}
