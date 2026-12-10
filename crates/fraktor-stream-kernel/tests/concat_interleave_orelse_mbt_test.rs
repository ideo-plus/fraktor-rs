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

//! 1:1 replay of `specs/concat_interleave_orelse.qnt` on the real `Concat` and `Interleave`
//! stages wired by `GraphDsl` (#1891).
//!
//! The sink pulls again after every element, so the junction always holds demand on exactly one
//! input: `activeIdx` is that input. `segCount` is measured on a fresh replay of the same prefix by
//! pushing on the active input until the demand moves; it is not observable once the other input
//! has closed (the junction then never switches) or the stage has stopped, and is skipped there.

extern crate fraktor_actor;

use std::{collections::BTreeMap, panic};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::{Concat, GraphDsl, GraphStage, Inlet, Interleave, Outlet, UniformFanInShape},
  interpreter::GraphInterpreter,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_kernel_domain::port::{PortPhase, PortState};
use serde::Deserialize;

const LIMIT: usize = 1_000;
const SOURCES: [usize; 2] = [0, 1];
const OUT: usize = 2;

#[derive(Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
struct TraceRow {
  action: String,
  active_idx: usize,
  seg_count: usize,
  in0_closed: bool,
  in1_closed: bool,
  stage_state: u8,
}

struct IdleSource;

impl OutHandler for IdleSource {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct SourceStage;

impl GraphStage for SourceStage {
  type Shape = Outlet<i32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic(self, _in_connections: Vec<usize>, out_connections: Vec<usize>) -> StageLogic {
    let mut logic = StageLogic::new(Vec::new(), out_connections);
    logic.set_out_handler(0, Box::new(IdleSource));
    logic
  }
}

struct PullingSink;

impl InHandler for PullingSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<i32>(InletId::new(0))?;
    cx.pull(InletId::new(0)).map_err(|error| StreamError::from_message(format!("{error:?}")))
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    Ok(())
  }
}

struct SinkStage;

impl GraphStage for SinkStage {
  type Shape = Inlet<i32>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic(self, in_connections: Vec<usize>, _out_connections: Vec<usize>) -> StageLogic {
    let mut logic = StageLogic::new(in_connections, Vec::new());
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(|error| StreamError::from_message(format!("{error:?}"))));
    logic.set_in_handler(0, Box::new(PullingSink));
    logic
  }
}

struct Init {
  kind: u8,
  eager_close: bool,
  segment_size: usize,
}

fn parse_init(init: &str) -> Init {
  let args: Vec<&str> = init.trim_start_matches("initOp(").trim_end_matches(')').split(',').map(str::trim).collect();
  Init {
    kind: args[0].parse().expect("opKind"),
    eager_close: args[1] == "true",
    segment_size: args[2].parse().expect("segSize"),
  }
}

fn wire<S>(stage: S) -> GraphInterpreter
where
  S: GraphStage<Shape = UniformFanInShape<i32>>,
{
  let mut b = GraphDsl::new();
  let source0 = b.add(SourceStage);
  let source1 = b.add(SourceStage);
  let junction = b.add(stage);
  let sink = b.add(SinkStage);
  b.connect(source0, junction.in_port(0)).unwrap();
  b.connect(source1, junction.in_port(1)).unwrap();
  b.connect(junction.outlet(), sink).unwrap();
  let mut interpreter = b.build().expect("closed fan-in graph");
  interpreter.init();
  interpreter.execute(LIMIT);
  interpreter
}

fn build(init: &Init) -> GraphInterpreter {
  match init.kind {
    | 0 => wire(Concat::<i32>::new(2).unwrap()),
    | 1 => wire(Interleave::<i32>::new(2, init.segment_size, init.eager_close).unwrap()),
    | kind => panic!("opKind {kind} is not implemented in stage 5B-1"),
  }
}

fn has_demand(state: PortState) -> bool {
  !state.in_closed && !state.out_closed && matches!(state.phase, PortPhase::Pulling | PortPhase::OutReady)
}

fn active_input(interpreter: &GraphInterpreter) -> Option<usize> {
  SOURCES.into_iter().find(|&conn| has_demand(interpreter.port_state(conn)))
}

fn push_active(interpreter: &mut GraphInterpreter) {
  let source = active_input(interpreter).expect("the junction pulls its active input");
  interpreter
    .with_stage_context(source, |cx| cx.push(OutletId::new(0), 1))
    .expect("source running")
    .expect("push accepted");
  interpreter.execute(LIMIT);
}

fn finish_active(interpreter: &mut GraphInterpreter) {
  let source = active_input(interpreter).expect("the junction pulls its active input");
  interpreter.with_stage_context(source, |cx| cx.complete(OutletId::new(0))).expect("source running");
  interpreter.execute(LIMIT);
}

fn fail_other(interpreter: &mut GraphInterpreter) {
  let active = active_input(interpreter).unwrap_or(0);
  let other = 1 - active;
  interpreter
    .with_stage_context(other, |cx| cx.fail(OutletId::new(0), StreamError::from_message("upstream failure")))
    .expect("source running");
  interpreter.execute(LIMIT);
}

fn apply(interpreter: &mut GraphInterpreter, action: &str) {
  match action {
    | "concatPush" | "interleavePush" => push_active(interpreter),
    | "concatActiveFinish" | "interleaveActiveFinish" => finish_active(interpreter),
    | "concatUpstreamFail" | "interleaveUpstreamFail" => fail_other(interpreter),
    | "bugConcatPullsSecondEarly" | "bugInterleaveForgetsCounterReset" | "idle" => {},
    | other => panic!("unexpected Quint action: {other}"),
  }
}

fn stage_state(interpreter: &GraphInterpreter) -> u8 {
  let out = interpreter.port_state(OUT);
  if out.in_failed {
    2
  } else if out.out_closed {
    1
  } else {
    0
  }
}

fn replay_prefix(init: &Init, rows: &[TraceRow]) -> GraphInterpreter {
  let mut interpreter = build(init);
  for row in &rows[1..] {
    apply(&mut interpreter, &row.action);
  }
  interpreter
}

fn measured_seg_count(init: &Init, rows: &[TraceRow]) -> Option<usize> {
  let mut interpreter = replay_prefix(init, rows);
  let start = active_input(&interpreter)?;
  if interpreter.port_state(1 - start).in_closed {
    return None;
  }
  for pushed in 1..=init.segment_size {
    push_active(&mut interpreter);
    if active_input(&interpreter) != Some(start) {
      return Some(init.segment_size - pushed);
    }
  }
  Some(init.segment_size)
}

fn replay_run(run_name: &str, rows: &[TraceRow]) {
  let init = parse_init(&rows[0].action);
  let mut interpreter = build(&init);
  for (idx, row) in rows.iter().enumerate() {
    if idx > 0 {
      apply(&mut interpreter, &row.action);
    }
    let step = format!("{run_name} step {idx} ({})", row.action);
    let state = stage_state(&interpreter);
    assert_eq!(state, row.stage_state, "{step}: stageState");
    assert_eq!(interpreter.port_state(SOURCES[0]).in_closed, row.in0_closed, "{step}: in0Closed");
    assert_eq!(interpreter.port_state(SOURCES[1]).in_closed, row.in1_closed, "{step}: in1Closed");
    if state != 0 {
      continue;
    }
    assert_eq!(active_input(&interpreter), Some(row.active_idx), "{step}: activeIdx");
    if init.kind == 1 {
      if let Some(seg_count) = measured_seg_count(&init, &rows[..=idx]) {
        assert_eq!(seg_count, row.seg_count, "{step}: segCount");
      }
    }
  }
}

fn traces(json: &str) -> BTreeMap<String, Vec<TraceRow>> {
  let traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(json).expect("decode concat_interleave_orelse traces");
  assert!(!traces.is_empty());
  traces
}

#[test]
fn concat_interleave_orelse_runs_replay() {
  for (run_name, rows) in &traces(include_str!("concat_interleave_orelse_traces.json")) {
    replay_run(run_name, rows);
  }
}

#[test]
fn concat_interleave_orelse_rejects_broken_modes() {
  for fixture in [
    include_str!("concat_interleave_orelse_bug_runs_traces.json"),
    include_str!("concat_interleave_orelse_never_switch_segment_traces.json"),
  ] {
    for (run_name, rows) in &traces(fixture) {
      assert!(
        panic::catch_unwind(|| replay_run(run_name, rows)).is_err(),
        "{run_name}: the real Concat and Interleave stages must reject the broken trace"
      );
    }
  }
}
