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

//! 1:1 Quint model-based test replay for
//! `crates/fraktor-actor-typed/specs/typed_behavior_interceptor.qnt`.

use std::{
  collections::BTreeMap,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicI64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_typed::{
  behavior::{Behavior, Behaviors, MessageTransformer, Signal},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::BehaviorTestKit};
use serde::Deserialize;

#[derive(Deserialize)]
struct BigInt {
  #[serde(rename = "#bigint")]
  value: String,
}

impl BigInt {
  fn as_i64(&self) -> i64 {
    self.value.parse().expect("valid Quint bigint")
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
  alive: bool,
  conflict_panicked: bool,
  transform_depth: BigInt,
  transformed_count: BigInt,
  bypassed_count: BigInt,
  unhandled_count: BigInt,
  delivered_count: BigInt,
  signal_count: BigInt,
  last_outcome: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct OuterMsg {
  matched: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum InnerMsg {
  Transformed,
  DirectBypass,
}

struct ReplayHarness {
  kit: BehaviorTestKit<OuterMsg>,
  transformed_count: Arc<AtomicI64>,
  bypassed_count: Arc<AtomicI64>,
  delivered_count: Arc<AtomicI64>,
  signal_count: Arc<AtomicI64>,
  unhandled_count: i64,
  alive: bool,
  conflict_panicked: bool,
  last_outcome: String,
}

impl ReplayHarness {
  fn new() -> Self {
    let transformed_count = Arc::new(AtomicI64::new(0));
    let bypassed_count = Arc::new(AtomicI64::new(0));
    let delivered_count = Arc::new(AtomicI64::new(0));
    let signal_count = Arc::new(AtomicI64::new(0));

    let counter = Arc::clone(&transformed_count);
    let primary_transformer = MessageTransformer::new(move |msg: OuterMsg| {
      if msg.matched {
        counter.fetch_add(1, Ordering::SeqCst);
        Some(InnerMsg::Transformed)
      } else {
        None
      }
    });

    let behavior =
      Self::build_inner(Arc::clone(&delivered_count), Arc::clone(&bypassed_count), Arc::clone(&signal_count))
        .transform_messages(&primary_transformer);

    Self {
      kit: BehaviorTestKit::new(behavior),
      transformed_count,
      bypassed_count,
      delivered_count,
      signal_count,
      unhandled_count: 0,
      alive: true,
      conflict_panicked: false,
      last_outcome: String::from("Started"),
    }
  }

  fn build_inner(
    delivered_count: Arc<AtomicI64>,
    bypassed_count: Arc<AtomicI64>,
    signal_count: Arc<AtomicI64>,
  ) -> Behavior<InnerMsg> {
    Behaviors::receive_with_signal(
      move |_ctx, msg: InnerMsg| {
        delivered_count.fetch_add(1, Ordering::SeqCst);
        if msg == InnerMsg::DirectBypass {
          bypassed_count.fetch_add(1, Ordering::SeqCst);
        }
        Behaviors::same()
      },
      move |_ctx, _signal: &Signal| {
        signal_count.fetch_add(1, Ordering::SeqCst);
        Behaviors::same()
      },
    )
  }

  fn wrap_with_transform(&mut self, matcher_id: i64) {
    if matcher_id == 1 {
      let t = Arc::clone(&self.transformed_count);
      let d = Arc::clone(&self.delivered_count);
      let s = Arc::clone(&self.signal_count);
      let same_pf = MessageTransformer::new(move |msg: OuterMsg| {
        if msg.matched {
          t.fetch_add(1, Ordering::SeqCst);
          Some(msg)
        } else {
          None
        }
      });
      let doubled = Behaviors::receive_with_signal(
        move |_ctx, _msg: OuterMsg| {
          d.fetch_add(1, Ordering::SeqCst);
          Behaviors::same()
        },
        move |_ctx, _sig: &Signal| {
          s.fetch_add(1, Ordering::SeqCst);
          Behaviors::same()
        },
      )
      .transform_messages(&same_pf)
      .transform_messages(&same_pf);
      self.kit = BehaviorTestKit::new(doubled);
      self.last_outcome = String::from("Deduplicated");
      return;
    }

    let wrapped = self.kit.current_behavior().clone().transform_messages(|msg: OuterMsg| Some(msg));
    let result = panic::catch_unwind(AssertUnwindSafe(|| BehaviorTestKit::new(wrapped)));
    match result {
      | Ok(kit) => {
        self.kit = kit;
        self.last_outcome = String::from("Wrapped");
      },
      | Err(_) => {
        self.alive = false;
        self.conflict_panicked = true;
        self.last_outcome = String::from("ConflictPanic");
      },
    }
  }

  fn receive_message(&mut self, type_matches: bool, pf_matches: bool) {
    if !type_matches {
      self.kit.self_inbox().actor_ref().unsafe_upcast::<InnerMsg>().tell(InnerMsg::DirectBypass);
      self.kit.run_one();
      self.last_outcome = String::from("Bypassed");
      return;
    }
    self.kit.run(OuterMsg { matched: pf_matches });
    if self.kit.returned_behavior().is_unhandled() {
      self.unhandled_count += 1;
      self.last_outcome = String::from("Unhandled");
    } else {
      self.last_outcome = String::from("Transformed");
    }
  }

  fn receive_signal(&mut self) {
    self.kit.signal(&Signal::PostStop);
    self.last_outcome = String::from("Signal");
  }

  fn step(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "wrapWithTransform(1)" => self.wrap_with_transform(1),
      | "wrapWithTransform(2)" => self.wrap_with_transform(2),
      | "receiveMessage(true, true)" => self.receive_message(true, true),
      | "receiveMessage(true, false)" => self.receive_message(true, false),
      | "receiveMessage(false, true)" => self.receive_message(false, true),
      | "receiveSignal" => self.receive_signal(),
      | other if other.starts_with("all {") => {},
      | other => panic!("unexpected Quint action: {other}"),
    }
  }

  fn check(&self, expected: &State) -> Result<(), String> {
    if self.alive != expected.alive {
      return Err(format!("alive: got {}, expected {}", self.alive, expected.alive));
    }
    if self.conflict_panicked != expected.conflict_panicked {
      return Err(format!("conflictPanicked: got {}, expected {}", self.conflict_panicked, expected.conflict_panicked));
    }
    if expected.transform_depth.as_i64() != 1 {
      return Err(format!(
        "transformDepth: Rust always maintains depth <= 1, trace expects {}",
        expected.transform_depth.as_i64()
      ));
    }
    let transformed = self.transformed_count.load(Ordering::SeqCst);
    if transformed != expected.transformed_count.as_i64() {
      return Err(format!("transformedCount: got {transformed}, expected {}", expected.transformed_count.as_i64()));
    }
    let bypassed = self.bypassed_count.load(Ordering::SeqCst);
    if bypassed != expected.bypassed_count.as_i64() {
      return Err(format!("bypassedCount: got {bypassed}, expected {}", expected.bypassed_count.as_i64()));
    }
    if self.unhandled_count != expected.unhandled_count.as_i64() {
      return Err(format!(
        "unhandledCount: got {}, expected {}",
        self.unhandled_count,
        expected.unhandled_count.as_i64()
      ));
    }
    let delivered = self.delivered_count.load(Ordering::SeqCst);
    if delivered != expected.delivered_count.as_i64() {
      return Err(format!("deliveredCount: got {delivered}, expected {}", expected.delivered_count.as_i64()));
    }
    let signals = self.signal_count.load(Ordering::SeqCst);
    if signals != expected.signal_count.as_i64() {
      return Err(format!("signalCount: got {signals}, expected {}", expected.signal_count.as_i64()));
    }
    if self.last_outcome != expected.last_outcome {
      return Err(format!("lastOutcome: got {}, expected {}", self.last_outcome, expected.last_outcome));
    }
    Ok(())
  }
}

fn replay_fixture(json: &str) -> Result<(), String> {
  let traces: BTreeMap<String, Vec<State>> = serde_json::from_str(json).expect("valid trace fixture json");
  for (name, states) in traces {
    let mut harness = ReplayHarness::new();
    for (idx, state) in states.iter().enumerate() {
      harness.step(&state.action);
      harness.check(state).map_err(|err| format!("{name} step {idx} ({}): {err}", state.action))?;
    }
  }
  Ok(())
}

#[test]
fn typed_behavior_interceptor_replays_selected_runs() {
  let json = include_str!("typed_behavior_interceptor_traces.json");
  if let Err(err) = replay_fixture(json) {
    panic!("positive Quint trace replay failed: {err}");
  }
}

#[test]
fn typed_behavior_interceptor_rejects_broken_mutants() {
  let mutants = [
    ("different_transform_allowed", include_str!("typed_behavior_interceptor_different_transform_allowed_traces.json")),
    ("same_transform_duplicates", include_str!("typed_behavior_interceptor_same_transform_duplicates_traces.json")),
    (
      "mismatch_intercepted_instead_of_bypassed",
      include_str!("typed_behavior_interceptor_mismatch_intercepted_instead_of_bypassed_traces.json"),
    ),
  ];
  for (name, json) in mutants {
    assert!(replay_fixture(json).is_err(), "mutant `{name}` must be rejected by Rust replay");
  }
}

#[test]
fn heterogeneous_inner_self_send_and_inner_timers_bypass_outer_interceptor() {
  let mut kit = ActorTestKit::new("TypedInterceptorHeterogeneousBypass");
  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.actor_ref().clone();

  let behavior = Behaviors::with_timers(move |timers| {
    timers.start_single_timer("tick", String::from("from-timer"), Duration::from_millis(10));
    let probe_ref = probe_ref.clone();
    Behaviors::receive(move |ctx: &mut dyn ActorContext<String>, msg: String| {
      assert!(ctx.as_erased_context().is_some());
      if msg == "trigger-self" {
        ctx.self_ref().tell(String::from("from-self"));
      }
      probe_ref.tell(msg);
      Behaviors::same()
    })
  })
  .transform_messages(|n: i32| if n == 1 { Some(String::from("trigger-self")) } else { Some(format!("num:{n}")) });

  let actor = kit.spawn(behavior);
  probe.expect_message(String::from("from-timer"));

  actor.tell(1);
  probe.expect_message(String::from("trigger-self"));
  probe.expect_message(String::from("from-self"));

  actor.tell(7);
  probe.expect_message(String::from("num:7"));
  kit.shutdown_test_kit();
}

#[test]
fn heterogeneous_inner_context_preserves_current_behavior_and_failure_slot() {
  let behavior = Behaviors::receive(|ctx: &mut dyn ActorContext<String>, msg: String| {
    let current = ctx.current_behavior();
    assert!(current.is_alive());
    assert!(ctx.keep_behavior_on_failure(&current));
    assert!(ctx.take_behavior_on_failure().is_some());
    if msg == "dead" {
      ctx.send_to_dead_letters(msg);
    }
    Behaviors::same()
  })
  .transform_messages(|n: i32| Some(if n == 0 { String::from("dead") } else { n.to_string() }));

  let mut kit = BehaviorTestKit::new(behavior);
  kit.run(1);
  kit.run(0);
}
