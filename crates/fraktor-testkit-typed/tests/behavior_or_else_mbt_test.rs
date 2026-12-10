// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the runs of `crates/fraktor-actor-typed/specs/behavior_or_else.qnt`
//! directly against real `fraktor-actor-typed` composed `Behavior`s and
//! delegating `BehaviorInterceptor` (#1552).

use std::{
  any::Any,
  collections::BTreeMap,
  sync::{
    atomic::{AtomicI32, AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, ReceiveTarget, Signal, SignalTarget},
  context::ActorContext,
};
use fraktor_testkit_typed::behavior_test_kit::{BehaviorTestKit, TestInbox};
use serde::Deserialize;
use serde_json::{from_str, from_value, Map, Value};

#[derive(Clone, Debug)]
enum Ping {
  Ping1(ActorRef<Pong>),
  Ping2(ActorRef<Pong>),
  Ping3(ActorRef<Pong>),
  Other,
  Stop1,
  Err2,
}

#[derive(Debug, PartialEq, Eq)]
struct Pong(i32);

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  alive: bool,
  c1: i32,
  c2: i32,
  c3: i32,
  last_msg: String,
  last_matched: i32,
  last_invoked_count: i32,
  last_reply: i32,
  unhandled_count: i32,
  in_flight_err: bool,
  post_stop_delivered: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  actor: Observed,
}

struct ProbeCounters {
  c1: AtomicI32,
  c2: AtomicI32,
  c3: AtomicI32,
  last_matched: AtomicI32,
  last_invoked: AtomicUsize,
  post_stop_seen: AtomicUsize,
}

impl ProbeCounters {
  fn new() -> Self {
    Self {
      c1: AtomicI32::new(0),
      c2: AtomicI32::new(0),
      c3: AtomicI32::new(0),
      last_matched: AtomicI32::new(0),
      last_invoked: AtomicUsize::new(0),
      post_stop_seen: AtomicUsize::new(0),
    }
  }

  fn reset_step(&self) {
    self.last_matched.store(0, Ordering::SeqCst);
    self.last_invoked.store(0, Ordering::SeqCst);
  }
}

struct OrElseInterceptor {
  handlers: Mutex<Vec<Behavior<Ping>>>,
  probes: Arc<ProbeCounters>,
}

impl OrElseInterceptor {
  fn new(initial_handlers: Vec<Behavior<Ping>>, probes: Arc<ProbeCounters>) -> Self {
    Self { handlers: Mutex::new(initial_handlers), probes }
  }

  fn handler(&self, index: usize) -> Option<Behavior<Ping>> {
    self.handlers.lock().expect("handlers lock").get(index).cloned()
  }
}

impl BehaviorInterceptor<Ping> for OrElseInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Ping>,
    message: Ping,
    target: &ReceiveTarget<'_, Ping>,
  ) -> Result<Behavior<Ping>, ActorError> {
    let mut index = 0;
    while let Some(handler) = self.handler(index) {
      let next = handler.interpret_message(ctx, message.clone())?;
      if next.is_unhandled() {
        index += 1;
      } else if !next.is_alive() {
        return Ok(next);
      } else {
        let canonical = next.canonicalize(&handler, ctx)?;
        self.handlers.lock().expect("handlers lock")[index] = canonical;
        return Ok(Behaviors::same());
      }
    }
    target.apply(ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<Ping>,
    signal: &Signal,
    target: &SignalTarget<'_, Ping>,
  ) -> Result<Behavior<Ping>, ActorError> {
    if matches!(signal, Signal::PostStop) {
      self.probes.post_stop_seen.fetch_add(1, Ordering::SeqCst);
    }
    target.apply(ctx, signal)
  }

  fn is_same(&self, other: &dyn BehaviorInterceptor<Ping>) -> bool {
    let other: &dyn Any = other;
    other.is::<OrElseInterceptor>()
  }
}

fn handler1(count: i32, probes: Arc<ProbeCounters>) -> Behavior<Ping> {
  Behaviors::receive_message_partial(move |message| match message {
    | Ping::Ping1(reply_to) => {
      let next_count = count + 1;
      probes.c1.store(next_count, Ordering::SeqCst);
      probes.last_matched.store(1, Ordering::SeqCst);
      probes.last_invoked.fetch_add(1, Ordering::SeqCst);
      reply_to.tell(Pong(next_count));
      Some(handler1(next_count, Arc::clone(&probes)))
    },
    | Ping::Stop1 => {
      probes.last_matched.store(1, Ordering::SeqCst);
      probes.last_invoked.fetch_add(1, Ordering::SeqCst);
      Some(Behaviors::stopped())
    },
    | _ => None,
  })
}

fn handler2(count: i32, probes: Arc<ProbeCounters>) -> Behavior<Ping> {
  Behaviors::try_receive_message(move |message| match message {
    | Ping::Ping2(reply_to) => {
      let next_count = count + 1;
      probes.c2.store(next_count, Ordering::SeqCst);
      probes.last_matched.store(2, Ordering::SeqCst);
      probes.last_invoked.fetch_add(1, Ordering::SeqCst);
      reply_to.tell(Pong(next_count));
      Ok(handler2(next_count, Arc::clone(&probes)))
    },
    | Ping::Err2 => {
      probes.last_matched.store(2, Ordering::SeqCst);
      probes.last_invoked.fetch_add(1, Ordering::SeqCst);
      Err(ActorError::custom("handler2_in_flight_err"))
    },
    | _ => Ok(Behaviors::unhandled()),
  })
}

fn handler3(count: i32, probes: Arc<ProbeCounters>) -> Behavior<Ping> {
  Behaviors::receive_message_partial(move |message| match message {
    | Ping::Ping3(reply_to) => {
      let next_count = count + 1;
      probes.c3.store(next_count, Ordering::SeqCst);
      probes.last_matched.store(3, Ordering::SeqCst);
      probes.last_invoked.fetch_add(1, Ordering::SeqCst);
      reply_to.tell(Pong(next_count));
      Some(handler3(next_count, Arc::clone(&probes)))
    },
    | _ => None,
  })
}

fn intercepted_or_else(probes: Arc<ProbeCounters>) -> Behavior<Ping> {
  let handlers =
    vec![handler1(0, Arc::clone(&probes)), handler2(0, Arc::clone(&probes)), handler3(0, Arc::clone(&probes))];
  Behaviors::intercept(move || OrElseInterceptor::new(handlers.clone(), Arc::clone(&probes)), Behaviors::empty())
}

fn function_or_else(counters: BTreeMap<&'static str, i32>) -> Behavior<Ping> {
  Behaviors::receive_message(move |message| {
    let mut next = counters.clone();
    match message {
      | Ping::Ping1(reply_to) => {
        let count = next.get("ping1").copied().unwrap_or(0) + 1;
        next.insert("ping1", count);
        reply_to.tell(Pong(count));
        function_or_else(next)
      },
      | Ping::Ping2(reply_to) => {
        let count = next.get("ping2").copied().unwrap_or(0) + 1;
        next.insert("ping2", count);
        reply_to.tell(Pong(count));
        function_or_else(next)
      },
      | Ping::Ping3(reply_to) => {
        let count = next.get("ping3").copied().unwrap_or(0) + 1;
        next.insert("ping3", count);
        reply_to.tell(Pong(count));
        function_or_else(next)
      },
      | Ping::Other => Behaviors::unhandled(),
      | Ping::Stop1 => Behaviors::stopped(),
      | Ping::Err2 => Behaviors::unhandled(),
    }
  })
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let parsed: Map<String, Value> = from_str(json).expect("fixture decodes");
  parsed.into_iter().map(|(name, rows)| (name, from_value(rows).expect("rows decode"))).collect()
}

fn initial_observed() -> Observed {
  Observed {
    alive: true,
    c1: 0,
    c2: 0,
    c3: 0,
    last_msg: String::from("None"),
    last_matched: 0,
    last_invoked_count: 0,
    last_reply: 0,
    unhandled_count: 0,
    in_flight_err: false,
    post_stop_delivered: false,
  }
}

fn drain_reply(inbox: &TestInbox<Pong>) -> i32 {
  if inbox.has_messages() {
    inbox.receive_message().0
  } else {
    0
  }
}

fn apply_message_step(
  behavior: &mut Behavior<Ping>,
  ctx: &mut dyn ActorContext<Ping>,
  message: Ping,
  label: &str,
  inbox: &TestInbox<Pong>,
  probes: &ProbeCounters,
  state: &mut Observed,
) {
  probes.reset_step();
  match behavior.interpret_message(ctx, message) {
    | Ok(next) => {
      if next.is_unhandled() {
        state.unhandled_count += 1;
      }
      let canonical = next.canonicalize(behavior, ctx).expect("canonicalize succeeds");
      *behavior = canonical;
      state.alive = behavior.is_alive();
      state.in_flight_err = false;
    },
    | Err(_) => {
      state.in_flight_err = true;
    },
  }
  state.c1 = probes.c1.load(Ordering::SeqCst);
  state.c2 = probes.c2.load(Ordering::SeqCst);
  state.c3 = probes.c3.load(Ordering::SeqCst);
  state.last_msg = String::from(label);
  state.last_matched = probes.last_matched.load(Ordering::SeqCst);
  state.last_invoked_count = probes.last_invoked.load(Ordering::SeqCst) as i32;
  state.last_reply = drain_reply(inbox);
}

fn replay_interceptor(rows: &[Row]) -> Result<(), Box<Diverged>> {
  assert_eq!(rows.first().map(|r| r.action.as_str()), Some("init"));
  let probes = Arc::new(ProbeCounters::new());
  let inbox = TestInbox::<Pong>::named("mbt-reply");
  let mut stub = BehaviorTestKit::new(Behaviors::ignore::<Ping>());
  let mut behavior = intercepted_or_else(Arc::clone(&probes)).start(stub.context_mut()).expect("start succeeds");
  let mut state = initial_observed();

  for row in rows {
    match row.action.as_str() {
      | "init" => {},
      | "sendPing1" => apply_message_step(
        &mut behavior,
        stub.context_mut(),
        Ping::Ping1(inbox.actor_ref().clone()),
        "Ping1",
        &inbox,
        &probes,
        &mut state,
      ),
      | "sendPing2" => apply_message_step(
        &mut behavior,
        stub.context_mut(),
        Ping::Ping2(inbox.actor_ref().clone()),
        "Ping2",
        &inbox,
        &probes,
        &mut state,
      ),
      | "sendPing3" => apply_message_step(
        &mut behavior,
        stub.context_mut(),
        Ping::Ping3(inbox.actor_ref().clone()),
        "Ping3",
        &inbox,
        &probes,
        &mut state,
      ),
      | "sendPingOther" => {
        apply_message_step(&mut behavior, stub.context_mut(), Ping::Other, "PingOther", &inbox, &probes, &mut state)
      },
      | "stopHandler1" => {
        apply_message_step(&mut behavior, stub.context_mut(), Ping::Stop1, "Stop1", &inbox, &probes, &mut state)
      },
      | "sendErr2" => {
        apply_message_step(&mut behavior, stub.context_mut(), Ping::Err2, "Err2", &inbox, &probes, &mut state)
      },
      | "deliverPostStop" => {
        probes.reset_step();
        let was_alive = behavior.is_alive();
        let signal_result = behavior.interpret_signal(stub.context_mut(), &Signal::PostStop);
        assert!(signal_result.is_ok(), "PostStop must succeed");
        if was_alive {
          assert_eq!(probes.post_stop_seen.load(Ordering::SeqCst), 1, "interceptor must see PostStop");
        }
        behavior = Behaviors::stopped();
        state.alive = behavior.is_alive();
        state.last_msg = String::from("PostStop");
        state.last_matched = 0;
        state.last_invoked_count = 0;
        state.last_reply = 0;
        state.post_stop_delivered = true;
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    if state != row.state {
      return Err(Box::new(Diverged { step: row.action.clone(), model: row.state.clone(), actor: state }));
    }
  }
  Ok(())
}

fn replay_function_composition(rows: &[Row]) {
  let inbox = TestInbox::<Pong>::named("fn-reply");
  let mut testkit = BehaviorTestKit::new(function_or_else(BTreeMap::new()));
  for row in rows {
    match row.action.as_str() {
      | "init" => {},
      | "sendPing1" => {
        testkit.run(Ping::Ping1(inbox.actor_ref().clone()));
        assert_eq!(inbox.receive_message(), Pong(row.state.last_reply));
      },
      | "sendPing2" => {
        testkit.run(Ping::Ping2(inbox.actor_ref().clone()));
        assert_eq!(inbox.receive_message(), Pong(row.state.last_reply));
      },
      | "sendPing3" => {
        testkit.run(Ping::Ping3(inbox.actor_ref().clone()));
        assert_eq!(inbox.receive_message(), Pong(row.state.last_reply));
      },
      | "sendPingOther" => {
        testkit.run(Ping::Other);
        assert!(!inbox.has_messages());
      },
      | "stopHandler1" => {
        testkit.run(Ping::Stop1);
        assert!(!testkit.is_alive());
      },
      | "sendErr2" | "deliverPostStop" => {},
      | other => panic!("unexpected Quint action: {other}"),
    }
  }
}

#[test]
fn behavior_or_else_replays_positive_runs() {
  let traces = runs(include_str!("behavior_or_else_traces.json"));
  assert_eq!(traces.len(), 4);
  for (name, rows) in &traces {
    replay_interceptor(rows).unwrap_or_else(|div| panic!("run `{name}` diverged: {div:?}"));
    if name == "firstMatchingSequenceTest" || name == "unhandledFallthroughPreservesStateTest" {
      replay_function_composition(rows);
    }
  }
}

#[test]
fn behavior_or_else_rejects_mutant_controls() {
  let mutants: [(&str, &str, &str); 5] = [
    (
      "continue_after_first_match",
      include_str!("behavior_or_else_continue_after_first_match_traces.json"),
      "sendPing1",
    ),
    (
      "discard_matched_next_state",
      include_str!("behavior_or_else_discard_matched_next_state_traces.json"),
      "sendPing2",
    ),
    (
      "rewind_other_handler_state",
      include_str!("behavior_or_else_rewind_other_handler_state_traces.json"),
      "sendPing2",
    ),
    ("ignore_stop_from_handler", include_str!("behavior_or_else_ignore_stop_from_handler_traces.json"), "stopHandler1"),
    ("commit_on_handler_error", include_str!("behavior_or_else_commit_on_handler_error_traces.json"), "sendErr2"),
  ];

  for (label, json, expected_step) in mutants {
    let traces = runs(json);
    assert!(!traces.is_empty(), "mutant `{label}` must have at least one run");
    for (run_name, rows) in &traces {
      let err = replay_interceptor(rows)
        .expect_err(&format!("mutant `{label}` ({run_name}) must diverge from real fraktor-actor-typed"));
      assert_eq!(
        err.step, expected_step,
        "mutant `{label}` ({run_name}) diverged at `{}` instead of `{expected_step}`: {err:?}",
        err.step
      );
      assert_ne!(err.model, err.actor, "mutant `{label}` ({run_name}) must differ from real actor state");
    }
  }
}
