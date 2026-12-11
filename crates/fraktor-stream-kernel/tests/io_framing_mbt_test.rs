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

//! 1:1 MBT replay of the Quint run traces of `crates/fraktor-stream-kernel/specs/io_framing.qnt`
//! (`io_framing_traces.json`, written by `scripts/quint_run_fixtures.py stream_io_framing`) on the
//! real framing stages and `ByteStringParserStage` under one `GraphInterpreter` (#1900).
//!
//! Each Quint action drives the real stage: `pushByte` / `pushDelimiter` / `jsonOpen` / `jsonClose`
//! / `beginParse` push bytes, `onUpstreamFinish` completes upstream, `onPullAfterFinish` pulls,
//! `downstreamCancel` cancels; the other actions are internal steps of the stage. After every step
//! the replay checks that the real stage never reports a terminal state the model contradicts and
//! that the frames it emitted lie between the frames the model emitted and those it holds, and at
//! the end of a run that both agree on the outcome and, unless cancelled, on the frames.
//!
//! The parser runs use a collector that pulls inside `on_push`, so a pull reaches the parser while
//! its own push is still being delivered (`reentrantPull`); a nested handler call would fail the
//! stage with "state is re-entered", which the model does not allow.

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::bytes::{byte_iterator::ByteOrder, byte_string::ByteString};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  framing::{DelimiterFramingStage, JsonObjectParser, JsonObjectScannerStage, LengthFieldFramingStage},
  interpreter::{Connection, GraphInterpreter},
  io::{ByteReader, ByteStringParserStage, NextParseStep, ParseError, ParseResult, ParseStep},
  operators::FlowStage,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_kernel_domain::framing::{FrameLengthLimit, LengthFieldDecision, OuterByteClass};
use serde::Deserialize;

const LIMIT: usize = 10_000;
const MAX_FRAME: i32 = 2;
const RECURSION_LIMIT: u32 = 2;

#[derive(Default)]
struct Observed {
  emitted: usize,
  completed: bool,
  failed: bool,
  upstream_cancelled: bool,
}

type Shared = Arc<Mutex<Observed>>;

struct ManualUpstream {
  observed: Shared,
}

impl OutHandler for ManualUpstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.observed.lock().unwrap().upstream_cancelled = true;
    Ok(())
  }
}

struct Collector {
  observed: Shared,
  auto_demand: bool,
}

impl InHandler for Collector {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab_any(InletId::new(0));
    self.observed.lock().unwrap().emitted += 1;
    if self.auto_demand {
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.observed.lock().unwrap().completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.observed.lock().unwrap().failed = true;
    Ok(())
  }
}

/// `manual upstream -> stage -> collector` on one interpreter.
struct Pipeline {
  interpreter: GraphInterpreter,
  observed: Shared,
}

impl Pipeline {
  fn new(stage: Box<dyn FlowStage>, auto_demand: bool) -> Self {
    let observed = Shared::default();
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(ManualUpstream { observed: observed.clone() }));
    let operator = stage.create_logic(0, 1, &Attributes::none());
    let mut collector = StageLogic::new(vec![1], vec![]);
    collector.set_in_handler(0, Box::new(Collector { observed: observed.clone(), auto_demand }));
    let mut interpreter = GraphInterpreter::new(
      vec![upstream, operator, collector],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    interpreter.init();
    interpreter.execute(LIMIT);
    let mut pipeline = Self { interpreter, observed };
    pipeline.request();
    pipeline
  }

  fn request(&mut self) {
    self.interpreter.with_stage_context(2, |cx| {
      if !cx.has_been_pulled(InletId::new(0)) && !cx.is_closed_in(InletId::new(0)) {
        cx.pull(InletId::new(0)).expect("collector pull");
      }
    });
    self.interpreter.execute(LIMIT);
  }

  fn upstream_pulled(&mut self) -> bool {
    self.interpreter.with_stage_context(0, |cx| cx.is_available_out(OutletId::new(0))).unwrap_or(false)
  }

  fn send(&mut self, text: &str) {
    if !self.upstream_pulled() {
      self.request();
    }
    if self.upstream_pulled() {
      self
        .interpreter
        .with_stage_context(0, |cx| cx.push(OutletId::new(0), ByteString::from_string(text)).expect("demand"));
      self.interpreter.execute(LIMIT);
    }
  }

  fn complete(&mut self) {
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    self.interpreter.execute(LIMIT);
  }

  fn cancel(&mut self) {
    self.interpreter.with_stage_context(2, |cx| cx.cancel(InletId::new(0), None));
    self.interpreter.execute(LIMIT);
  }
}

/// Emits one element for each `\n`, consuming other bytes as they arrive.
struct LineParser;

impl ParseStep<i32> for LineParser {
  fn parse(&mut self, reader: &mut ByteReader) -> Result<ParseResult<i32>, ParseError> {
    while reader.read_byte()? != b'\n' {}
    Ok(ParseResult::new(Some(1), NextParseStep::Same))
  }

  fn can_work_with_partial_data(&self) -> bool {
    true
  }
}

/// Never produces an element (`parseNoProgress`).
struct NoProgress;

impl ParseStep<i32> for NoProgress {
  fn parse(&mut self, _reader: &mut ByteReader) -> Result<ParseResult<i32>, ParseError> {
    Ok(ParseResult::new(None, NextParseStep::Same))
  }
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "camelCase")]
struct FramingState {
  tail: usize,
  ready: usize,
  in_flight: usize,
  emitted: usize,
  allow_truncation: bool,
  completed: bool,
  failed: bool,
  cancelled: bool,
}

#[derive(Deserialize)]
struct TraceRow {
  action: String,
  st: FramingState,
}

type Traces = BTreeMap<String, Vec<TraceRow>>;

fn traces(json: &str) -> Traces {
  serde_json::from_str(json).expect("decode the io_framing traces")
}

fn has(rows: &[TraceRow], action: &str) -> bool {
  rows.iter().any(|row| row.action == action)
}

// The stage a run exercises: the JSON scanner, the parser, or delimiter framing.
fn stage_for(rows: &[TraceRow]) -> (Box<dyn FlowStage>, bool) {
  if has(rows, "jsonOpen") {
    (Box::new(JsonObjectScannerStage::new(64)), false)
  } else if has(rows, "parseNoProgress") {
    (Box::new(ByteStringParserStage::new(NoProgress).with_recursion_limit(RECURSION_LIMIT)), true)
  } else if has(rows, "beginParse") {
    (Box::new(ByteStringParserStage::new(LineParser)), true)
  } else {
    let allow = has(rows, "selectAllowTruncation");
    (Box::new(DelimiterFramingStage::new(ByteString::from_string("\n"), MAX_FRAME, allow)), false)
  }
}

fn held(state: &FramingState) -> usize {
  state.ready + state.in_flight + usize::from(state.allow_truncation && state.tail > 0)
}

fn replay(run: &str, rows: &[TraceRow]) {
  let (stage, auto_demand) = stage_for(rows);
  let mut pipeline = Pipeline::new(stage, auto_demand);
  let mut held_before = 0;
  for (index, row) in rows.iter().enumerate() {
    let at = format!("{run} step {index} ({})", row.action);
    match row.action.as_str() {
      | "init"
      | "idle"
      | "selectAllowTruncation"
      | "beginEmit"
      | "finishEmit"
      | "parseNoProgress"
      | "reentrantPull"
      | "endParse"
      | "resumeDeferredPull" => {},
      | "pushByte" => pipeline.send("a"),
      | "pushDelimiter" => pipeline.send("\n"),
      | "jsonOpen" => pipeline.send("{"),
      | "jsonClose" => pipeline.send("}"),
      | "beginParse" => pipeline.send("x"),
      | "onUpstreamFinish" => pipeline.complete(),
      | "onPullAfterFinish" => pipeline.request(),
      | "downstreamCancel" => pipeline.cancel(),
      | other => panic!("{at}: unexpected Quint action {other}"),
    }
    let st = &row.st;
    let observed = pipeline.observed.lock().unwrap();
    assert!(!(observed.completed && (st.failed || st.cancelled)), "{at}: completed where the model does not");
    assert!(!(observed.failed && (st.completed || st.cancelled)), "{at}: failed where the model does not");
    assert!(!st.cancelled || observed.upstream_cancelled, "{at}: the downstream cancel reaches upstream");
    assert!(
      !observed.upstream_cancelled || st.cancelled || observed.completed || observed.failed,
      "{at}: upstream cancelled without a cancel or a terminal state"
    );
    let held_now = if row.action == "downstreamCancel" { held_before } else { held(st) };
    assert!(observed.emitted >= st.emitted, "{at}: emitted {} < {}", observed.emitted, st.emitted);
    assert!(
      observed.emitted <= st.emitted + held_now,
      "{at}: emitted {} beyond {} + {held_now}",
      observed.emitted,
      st.emitted
    );
    held_before = held(st);
  }
  let last = &rows.last().expect("a run has steps").st;
  let observed = pipeline.observed.lock().unwrap();
  assert_eq!(observed.completed, last.completed, "{run}: completed");
  assert_eq!(observed.failed, last.failed, "{run}: failed");
  if !last.cancelled {
    assert_eq!(observed.emitted, last.emitted, "{run}: emitted");
  }
}

#[test]
fn io_framing_runs_replay_on_interpreter() {
  let runs = traces(include_str!("io_framing_traces.json"));
  assert_eq!(runs.len(), 8);
  for (run, rows) in &runs {
    replay(run, rows);
  }
}

#[test]
fn io_framing_rejects_negative_controls() {
  // Mutant traces of `io_framing.qnt` (scripts/quint_fixtures/stream_io_framing.py): the emit
  // callback counting one frame too many, and a truncated final frame that fails although allowed.
  for json in [
    include_str!("io_framing_double_count_emit_traces.json"),
    include_str!("io_framing_fail_allowed_truncation_traces.json"),
  ] {
    for (run, rows) in &traces(json) {
      assert!(
        catch_unwind(AssertUnwindSafe(|| replay(run, rows))).is_err(),
        "{run}: the replay must reject the mutant trace"
      );
    }
  }
}

#[test]
fn io_framing_pure_judgments_match_the_spec() {
  // The `pure def`s of `io_framing.qnt` checked by its runs (`lengthFieldDecisionTest`,
  // `delimiterTruncationTest`, `jsonPartialObjectFailsTest`).
  assert_eq!(LengthFieldDecision::decide(4, 8, 4, 8, false), LengthFieldDecision::Accept);
  assert_eq!(LengthFieldDecision::decide(5, 9, 4, 8, false), LengthFieldDecision::FrameTooLarge);
  assert_eq!(LengthFieldDecision::decide(-1, 3, 4, 8, false), LengthFieldDecision::NegativeLength);
  assert_eq!(LengthFieldDecision::decide(0, 3, 4, 8, true), LengthFieldDecision::BelowMinimumChunk);
  assert_eq!(LengthFieldDecision::decide(0, 4, 4, 8, false), LengthFieldDecision::Accept);
  assert!(FrameLengthLimit::new(MAX_FRAME).is_exceeded_by(3));
  assert!(!FrameLengthLimit::new(MAX_FRAME).is_exceeded_by(2));
  assert_eq!(OuterByteClass::of(true, false), OuterByteClass::ObjectStart);
  assert_eq!(OuterByteClass::of(false, true), OuterByteClass::Skip);
  assert_eq!(OuterByteClass::of(false, false), OuterByteClass::Invalid);
  let mut parser = JsonObjectParser::default();
  parser.offer(&ByteString::from_string("}"));
  assert!(parser.poll().is_err(), "bugCloseWithoutOpen: a closing brace outside an object is invalid");
  assert!(parser.can_complete());
}

struct Holding(Arc<()>);

impl ParseStep<i32> for Holding {
  fn parse(&mut self, reader: &mut ByteReader) -> Result<ParseResult<i32>, ParseError> {
    assert!(Arc::strong_count(&self.0) >= 1);
    Ok(ParseResult::new(Some(i32::from(reader.read_byte()?)), NextParseStep::Same))
  }
}

#[test]
fn io_framing_stages_release_their_closures() {
  // The user closures and parse steps live in state shared by both handlers; dropping the island
  // releases them, after completion and after an abrupt stop.
  let token = Arc::new(());
  let held = token.clone();
  let stage = LengthFieldFramingStage::with_compute_frame_size(1, 0, 100, ByteOrder::BigEndian, move |_, len| {
    assert!(Arc::strong_count(&held) >= 1);
    len + 1
  });
  let mut run = Pipeline::new(Box::new(stage), false);
  run.send("\u{1}a");
  run.complete();
  drop(run);
  assert_eq!(Arc::strong_count(&token), 1, "length field after completion");

  let mut run = Pipeline::new(Box::new(ByteStringParserStage::new(Holding(token.clone()))), true);
  run.send("ab");
  run.interpreter.finish();
  drop(run);
  assert_eq!(Arc::strong_count(&token), 1, "parser after abrupt stop");
}
