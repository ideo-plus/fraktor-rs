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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/actor_ref_backpressure_source.qnt`
//! against `ActorRefBackpressureSource` on `GraphInterpreter` (#1898).
//!
//! The eager stage actor delivers each message through its own async input; `popMailbox` marks
//! the next one in flight and `handleCurrent` runs it. The pending slot is private to the stage;
//! the replay checks its decisions: the emitted elements, the acks the producer receives, how the
//! stage ends, and the stage actor's lifetime.

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_probe;
  mod event_recorder;
  mod owned_source_element;
  mod test_system;
  mod test_time;

  pub(super) use actor_probe::ActorProbe;
  pub(super) use event_recorder::EventRecorder;
  pub(super) use owned_source_element::OwnedSourceElement;
  pub(super) use test_system::TestSystem;
  use test_time::TestTime;
}

use std::{
  collections::BTreeMap,
  panic,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefBackpressureSource, CompletionMatcher, CompletionStrategy, FailureMatcher},
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::InletId,
  stage::{InHandler, StageContext, StageLogic},
};
use serde::Deserialize;
use support::{ActorProbe, EventRecorder, OwnedSourceElement, TestSystem};

const LIMIT: usize = 10_000;
const NO_MSG: i64 = -9;

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct State {
  mailbox: Vec<i64>,
  current: i64,
  emitted: Vec<i64>,
  phase: i64,
  done_by: i64,
  acks: i64,
  ref_registered: bool,
  dead_letters: i64,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  s: State,
}

#[derive(Clone, Debug, PartialEq)]
struct AckMsg;
#[derive(Clone, Debug)]
struct Drain;
#[derive(Clone, Debug)]
struct Immediately;
#[derive(Clone, Debug)]
struct Fail;

#[derive(Default)]
struct Observed {
  emitted: Vec<i64>,
  completed: bool,
  failure: Option<StreamError>,
  demand: u64,
}

struct Downstream(Arc<Mutex<Observed>>);

impl InHandler for Downstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = OwnedSourceElement::grab(cx, InletId::new(0))?;
    let more = {
      let mut observed = self.0.lock().expect("observed");
      observed.emitted.push(element);
      observed.demand = observed.demand.saturating_sub(1);
      observed.demand > 0
    };
    if more {
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("observed").completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("observed").failure = Some(error);
    Ok(())
  }
}

struct Harness {
  system: ActorSystem,
  interpreter: GraphInterpreter,
  observed: Arc<Mutex<Observed>>,
  source_ref: ActorRef,
  producer: ActorProbe,
  events: EventRecorder,
  acks: i64,
  next_element: i64,
  shared_messages: Vec<Message>,
  cancelled: bool,
  in_flight: bool,
}

impl Harness {
  fn new() -> Self {
    let (mut system, supervisor) = TestSystem::start("ActorRefBackpressureSourceMbt");
    let events = EventRecorder::subscribe(&mut system);
    let producer = ActorProbe::new(&mut system);
    events.count_dead_letters_from(&producer.reference());
    let completion = CompletionMatcher::new(|message: &Message| {
      if message.is::<Drain>() {
        Some(CompletionStrategy::Draining)
      } else if message.is::<Immediately>() {
        Some(CompletionStrategy::Immediately)
      } else {
        None
      }
    });
    let failure = FailureMatcher::new(|message: &Message| {
      message.is::<Fail>().then(|| StreamError::from_message("failure message"))
    });
    let (source, source_ref) = ActorRefBackpressureSource::<i64>::new(None, Message::new(AckMsg), completion, failure)
      .create_logic(0, &Attributes::none(), &supervisor)
      .expect("stage actor");
    let observed = Arc::new(Mutex::new(Observed::default()));
    let mut downstream = StageLogic::new(vec![0], vec![]);
    downstream.set_in_handler(0, Box::new(Downstream(observed.clone())));
    let mut interpreter =
      GraphInterpreter::new(vec![source, downstream], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
        .with_supervisor(supervisor);
    interpreter.init();
    interpreter.execute(LIMIT);
    Self {
      system,
      interpreter,
      observed,
      source_ref,
      producer,
      events,
      acks: 0,
      next_element: 1,
      shared_messages: Vec::new(),
      cancelled: false,
      in_flight: false,
    }
  }

  fn tell(&mut self, message: Message) {
    self.source_ref.tell(message, self.producer.reference());
  }

  fn tell_element(&mut self) {
    let element = self.next_element;
    self.next_element += 1;
    self.tell(Message::new(element));
  }

  fn handle_current(&mut self) {
    self.in_flight = false;
    self.interpreter.run_async_inputs(1, LIMIT);
  }

  fn request_demand(&mut self) {
    self.observed.lock().expect("observed").demand += 1;
    self.interpreter.with_stage_context(1, |cx| {
      let inlet = InletId::new(0);
      if !cx.has_been_pulled(inlet) && !cx.is_closed_in(inlet) {
        cx.pull(inlet).expect("downstream pull");
      }
    });
    self.interpreter.execute(LIMIT);
  }

  fn cancel(&mut self) {
    self.cancelled = true;
    self.in_flight = false;
    self.interpreter.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None));
    self.interpreter.execute(LIMIT);
  }

  fn collect_acks(&mut self) {
    while let Some(message) = self.producer.receive(Duration::ZERO) {
      assert!(message.is::<AckMsg>(), "the producer only receives acks");
      self.acks += 1;
    }
  }

  fn phase_and_cause(&self) -> (i64, Option<i64>) {
    let observed = self.observed.lock().expect("observed");
    if observed.completed {
      (1, None)
    } else if let Some(error) = &observed.failure {
      let cause = if error.to_string().contains("Received new element before ack was signaled back") { 5 } else { 4 };
      (2, Some(cause))
    } else if self.cancelled {
      (3, Some(3))
    } else {
      (0, Some(0))
    }
  }

  fn check(&mut self, at: &str, s: &State) {
    self.events.settle(&self.system, usize::try_from(s.dead_letters).unwrap_or(0), 0);
    self.collect_acks();
    let emitted = self.observed.lock().expect("observed").emitted.clone();
    assert!(emitted == s.emitted, "{at} emitted: got {emitted:?}, expected {:?}", s.emitted);
    let (phase, cause) = self.phase_and_cause();
    assert_eq!(phase, s.phase, "{at} phase");
    if let Some(cause) = cause {
      assert_eq!(cause, s.done_by, "{at} doneBy");
    } else {
      assert!(s.done_by == 1 || s.done_by == 2, "{at} completion is BY_DRAIN or BY_IMMEDIATE");
    }
    assert_eq!(self.acks, s.acks, "{at} acks");
    let queued = i64::try_from(self.interpreter.async_inputs().len()).expect("small");
    let model_queued = i64::try_from(s.mailbox.len()).expect("small") + i64::from(s.current != NO_MSG);
    assert_eq!(queued, model_queued, "{at} mailbox+current");
    assert_eq!(self.in_flight, s.current != NO_MSG, "{at} current");
    assert_eq!(!self.system.is_actor_terminated(&self.source_ref), s.ref_registered, "{at} refRegistered");
    assert_eq!(i64::try_from(self.events.dead_letters()).expect("small"), s.dead_letters, "{at} deadLetters");
  }
}

fn replay_steps(run: &str, rows: &[Row]) {
  let mut h = Harness::new();
  for (index, row) in rows.iter().enumerate() {
    let action = row.action.as_str();
    match action {
      | "init" => {},
      | "tellElement" => h.tell_element(),
      | "tellOwnedOutOfType" => {
        let id = h.next_element;
        h.next_element += 1;
        h.tell(Message::new(OwnedSourceElement(id)));
      },
      | "tellSharedOutOfType" => {
        let message = Message::new(OwnedSourceElement(h.next_element));
        h.next_element += 1;
        h.tell(message.clone());
        h.shared_messages.push(message);
      },
      | "tellControl(MSG_DRAIN)" => h.tell(Message::new(Drain)),
      | "tellControl(MSG_IMMEDIATE)" => h.tell(Message::new(Immediately)),
      | "tellControl(MSG_FAIL)" => h.tell(Message::new(Fail)),
      | "popMailbox" => h.in_flight = true,
      | "handleCurrent" | "handleOwnedOutOfType" | "handleSharedOutOfType" => h.handle_current(),
      | "requestDemand" => h.request_demand(),
      // The producer answers the ack at once: its next element arrives before anything else.
      | "reentrantTell" => {
        h.tell_element();
        h.handle_current();
      },
      | "cancelDownstream" => h.cancel(),
      | other => panic!("{run} step {index}: unexpected Quint action: {other}"),
    }
    h.check(&format!("{run} step {index} ({action})"), &row.s);
  }
}

/// Replays `rows` and returns the first diverging step and field, as the failed check names it.
fn replay_run(run: &str, rows: &[Row]) -> Result<(), String> {
  panic::catch_unwind(panic::AssertUnwindSafe(|| replay_steps(run, rows))).map_err(|payload| {
    let text = payload
      .downcast_ref::<String>()
      .cloned()
      .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_string()))
      .unwrap_or_default();
    let detail = text.split_once("failed: ").map_or(text.as_str(), |(_, detail)| detail);
    detail.lines().next().unwrap_or_default().to_string()
  })
}

fn load(json: &str) -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(json).expect("decode actor_ref_backpressure_source traces")
}

/// The step and field where each mutant run leaves the implementation.
const EXPECTED_REJECTIONS: &[(&str, &str)] =
  &[("emitAndAckEachElementTest", "emitAndAckEachElementTest step 5 (handleCurrent) acks")];

#[test]
fn actor_ref_backpressure_source_runs_replay_on_interpreter() {
  let traces = load(include_str!("actor_ref_backpressure_source_traces.json"));
  assert_eq!(traces.len(), 10);
  for (run, rows) in &traces {
    if let Err(mismatch) = replay_run(run, rows) {
      panic!("{mismatch}");
    }
  }
}

#[test]
fn actor_ref_backpressure_source_rejects_push_without_ack_mutant() {
  // Negative control: the mutant pushes the pending element without acking its producer
  // (`bugAckWithoutPush` mirrored); the stage acks every pushed element, so the replay must
  // reject it.
  let mutant = load(include_str!("actor_ref_backpressure_source_push_without_ack_traces.json"));
  assert!(!mutant.is_empty());
  for (run, rows) in &mutant {
    let expected =
      EXPECTED_REJECTIONS.iter().find(|(name, _)| name == run).map(|(_, mismatch)| (*mismatch).to_string());
    assert_eq!(replay_run(run, rows).err(), expected, "{run}: the mutant must fail on its own step and field");
  }
}

#[test]
fn actor_ref_backpressure_source_rejects_drop_owned_out_of_type_mutant() {
  let mutant = load(include_str!("actor_ref_backpressure_source_drop_owned_out_of_type_traces.json"));
  let run = "ownedOutOfTypeElementFollowsDemandTest";
  assert_eq!(mutant[run][4].s.emitted, Vec::<i64>::new());
  assert_eq!(mutant[run][4].s.acks, 0);
  assert_eq!(
    replay_run(run, &mutant[run]).err().as_deref(),
    Some("ownedOutOfTypeElementFollowsDemandTest step 4 (requestDemand) emitted: got [1], expected []"),
  );
}

#[test]
fn actor_ref_backpressure_source_rejects_drop_shared_out_of_type_mutant() {
  let mutant = load(include_str!("actor_ref_backpressure_source_drop_shared_out_of_type_traces.json"));
  let run = "sharedOutOfTypeElementFollowsDemandTest";
  assert_eq!(mutant[run][4].s.emitted, Vec::<i64>::new());
  assert_eq!(mutant[run][4].s.acks, 0);
  assert_eq!(
    replay_run(run, &mutant[run]).err().as_deref(),
    Some("sharedOutOfTypeElementFollowsDemandTest step 4 (requestDemand) emitted: got [1], expected []"),
  );
}
