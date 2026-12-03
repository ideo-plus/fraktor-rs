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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorSpec.scala
//
// The design is docs/design/issue-202-supervisor-spec.md (#202). Original test
// names are kept as comments next to each ported case. This file holds case 2
// so far; the other cases follow in #720, #721, #724 and #725.
//
// Case 2 ("restart properly when same instance is returned", L242-292) is an
// approximation, which the owner adopted (tracked in #747). The original's `Props(childInstance)`
// hands the same instance back on every restart, and Pekko's `newActor()` takes
// that already constructed instance (ActorCell.scala L640-657, Actor.scala
// L499-508). Whether a `Props` can return the same instance cannot be checked
// in Rust: the factory returns an owned `Box<dyn Actor>`, and
// `ActorCell::restart` builds the new value before it drops the old one, so
// the old value is still in the cell when the factory runs. The port keeps one
// shared body (`ChildBody`) across restarts instead, behind a thin actor the
// factory builds anew each time, and checks every observation the original
// makes through that body on the ordinary restart path.

use core::any::Any;
use core::time::Duration;

use std::panic::panic_any;
use std::sync::{Arc, Mutex, MutexGuard};

use fraktor_actor::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::supervision::{Directive, RestartLimit, RestartWindow, SupervisorStrategy};
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::implicit_sender::ImplicitSender;

const SPEC_SYSTEM_NAME: &str = "SupervisorSpec";

fn text_of(message: &Message) -> Option<&'static str> {
  message.downcast_ref::<&'static str>().copied()
}

// Original: `expectMsg("<text>")` for a text the actor builds with `+`, which
// the port sends as a `String`; `Message` compares only a `&'static str` with
// a text, so the `String` is taken and compared here.
fn expect_text(spec: &mut FraktorSpec, expected: &str) {
  let text: String = spec.expect_msg_type();
  assert_eq!(text, expected);
}

// Original: `OneForOneStrategy(maxNrOfRetries, withinTimeRange)(List(classOf[Exception]))`
fn one_for_one(max_retries: RestartLimit, window: RestartWindow) -> SupervisorStrategy {
  SupervisorStrategy::one_for_one_with_window(max_retries, window).with_decider(|_, _| Directive::Restart)
}

// Original: the members of `lazy val childInstance = new Actor { ... }`. They
// stay in one value across every restart, as the original's single instance
// keeps them.
struct ChildBody {
  test_actor: ActorRef,
  pre_restarts: u32,
  post_restarts: u32,
  pre_starts: u32,
  post_stops: u32,
}

impl ChildBody {
  // Original: `case "crash" => { testActor ! "crashed"; throw new RuntimeException("Expected") }`
  // and `case "ping" => sender() ! "pong"`. Returns whether the message asks to
  // crash, so the caller panics after it has released the body.
  fn receive(&mut self, context: &mut ActorContext<'_>, message: &Message) -> bool {
    match text_of(message) {
      | Some("crash") => {
        self.test_actor.tell("crashed", context.self_ref());
        true
      },
      | Some("ping") => {
        context.sender().tell("pong", context.self_ref());
        false
      },
      | _ => false,
    }
  }
}

// The thin actor the factory builds on every start and restart. Every hook
// goes to the shared body; the panic of "crash" happens after the lock is
// released, so the body's lock is never poisoned.
struct SharedInstance {
  body: Arc<Mutex<ChildBody>>,
}

impl SharedInstance {
  fn body(&self) -> MutexGuard<'_, ChildBody> {
    self.body.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }
}

impl Actor for SharedInstance {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    let crash = self.body().receive(context, &message);
    if crash {
      panic_any("Expected");
    }
  }

  // Original: `override def preStart(): Unit = { preStarts += 1; testActor ! ("preStart" + preStarts) }`
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    let mut body = self.body();
    body.pre_starts += 1;
    body.test_actor.tell(format!("preStart{}", body.pre_starts), context.self_ref());
  }

  // Original: `override def preRestart(reason: Throwable, message: Option[Any]): Unit = {
  //   preRestarts += 1; testActor ! ("preRestart" + preRestarts) }`
  fn pre_restart(&mut self, context: &mut ActorContext<'_>, _reason: &(dyn Any + Send), _message: Option<&Message>) {
    let mut body = self.body();
    body.pre_restarts += 1;
    body.test_actor.tell(format!("preRestart{}", body.pre_restarts), context.self_ref());
  }

  // Original: `override def postRestart(reason: Throwable): Unit = {
  //   postRestarts += 1; testActor ! ("postRestart" + postRestarts) }`
  fn post_restart(&mut self, context: &mut ActorContext<'_>) {
    let mut body = self.body();
    body.post_restarts += 1;
    body.test_actor.tell(format!("postRestart{}", body.post_restarts), context.self_ref());
  }

  // Original: `override def postStop(): Unit = { postStops += 1; testActor ! ("postStop" + postStops) }`
  fn post_stop(&mut self) {
    let mut body = self.body();
    body.post_stops += 1;
    let test_actor = body.test_actor.clone();
    test_actor.tell(format!("postStop{}", body.post_stops), test_actor.clone());
  }
}

// Original: the anonymous master of case 2. It creates the child in its
// constructor and forwards every message to it.
struct SameInstanceMaster {
  child_props: Props,
  child: Option<ActorRef>,
}

impl Actor for SameInstanceMaster {
  // Original: `val child = context.actorOf(Props(childInstance))`. The port's
  // recipe has no context, so `pre_start` creates it.
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    self.child = Some(context.actor_of(self.child_props.clone(), "child").expect("the master starts its child"));
  }

  // Original: `case msg => child.forward(msg)`. The case sends only text.
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    let child = self.child.clone().expect("the child was created in pre_start");
    if let Some(text) = text_of(&message) {
      child.tell(text, context.sender());
    }
  }

  // Original: `OneForOneStrategy(maxNrOfRetries = restarts)(List(classOf[Exception]))`
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    one_for_one(RestartLimit::new(3), RestartWindow::Unbounded)
  }
}

// "restart properly when same instance is returned" in { ... }
//
// Observations of the original, one per step:
// O1 the first start sends "preStart1" once
// O2 a ping before any crash is answered
// O3 each of three crashes sends "crashed", "preRestart" i, "postRestart" i
//    with i going 1, 2, 3 on the same body, and a ping after it is answered
// O4 the fourth crash sends "crashed" and "postStop1", and the child stops
// O5 exactly four `RuntimeException("Expected")` events
// O6 nothing more arrives within one second
#[test]
fn restart_properly_when_same_instance_is_returned() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let test_actor = spec.test_actor();
  let sender = ImplicitSender::self_actor_ref(&spec);
  let restarts: usize = 3; // max number of restarts

  // Original: `lazy val childInstance = new Actor { ... }`
  let body = Arc::new(Mutex::new(ChildBody {
    test_actor: test_actor.clone(),
    pre_restarts: 0,
    post_restarts: 0,
    pre_starts: 0,
    post_stops: 0,
  }));
  let child_props = Props::new(move || SharedInstance { body: Arc::clone(&body) });
  let master = spec
    .system_mut()
    .actor_of(Props::new(move || SameInstanceMaster { child_props: child_props.clone(), child: None }));

  // O1
  expect_text(&mut spec, "preStart1");

  // O2
  master.tell("ping", sender.clone());
  spec.expect_msg(&"pong");

  // O5: `filterEvents(EventFilter[RuntimeException]("Expected", occurrences = restarts + 1))`
  let filter =
    EventFilter::typed(core::any::type_name::<&str>()).with_message("Expected").with_occurrences(restarts + 1);
  spec.filter_events(&[filter], |spec| {
    // O3
    for i in 1..=restarts {
      master.tell("crash", sender.clone());
      spec.expect_msg(&"crashed");

      expect_text(spec, &format!("preRestart{i}"));
      expect_text(spec, &format!("postRestart{i}"));

      master.tell("ping", sender.clone());
      spec.expect_msg(&"pong");
    }
    // O4
    master.tell("crash", sender.clone());
    spec.expect_msg(&"crashed");
    expect_text(spec, "postStop1");
  });

  // O6
  spec.test_kit_mut().expect_no_message(Duration::from_secs(1));
  spec.terminate();
}
