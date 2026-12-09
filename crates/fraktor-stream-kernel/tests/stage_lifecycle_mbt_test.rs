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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/stage_lifecycle.qnt`
//! against `GraphInterpreter`, `StageLogic`, and `ShutdownCounter` (#1884).

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::StageLogic,
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceRow {
  action: String,
  started: bool,
  pre_start_count: usize,
  post_stop_count: usize,
  in_port_closed: bool,
  out_port_closed: bool,
  out_port_failed: bool,
  keep_going: bool,
  finalized: bool,
}

fn make_middle_stage_interpreter() -> (GraphInterpreter, Arc<AtomicUsize>, Arc<AtomicUsize>) {
  let pre_hits = Arc::new(AtomicUsize::new(0));
  let post_hits = Arc::new(AtomicUsize::new(0));

  let upstream = StageLogic::new(vec![], vec![0]);
  let mut middle = StageLogic::new(vec![0], vec![1]);
  let pre_clone = pre_hits.clone();
  middle.set_pre_start(move |_cx| {
    pre_clone.fetch_add(1, Ordering::SeqCst);
    Ok(())
  });
  let post_clone = post_hits.clone();
  middle.set_post_stop(move || {
    post_clone.fetch_add(1, Ordering::SeqCst);
  });
  let downstream = StageLogic::new(vec![1], vec![]);

  let interpreter = GraphInterpreter::new(
    vec![upstream, middle, downstream],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  (interpreter, pre_hits, post_hits)
}

fn replay_run(run_name: &str, rows: &[TraceRow]) {
  let (mut interp, pre, post) = make_middle_stage_interpreter();
  for (idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" | "finalizeStageAction" | "idle" => {},
      | "preStartStage" => interp.init(),
      | "enableKeepGoing" => {
        interp.with_stage_context(1, |cx| cx.set_keep_going(true));
      },
      | "disableKeepGoing" => {
        interp.with_stage_context(1, |cx| cx.set_keep_going(false));
      },
      | "closeInPort" => {
        interp.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None));
      },
      | "closeOutPort" => {
        interp.with_stage_context(1, |cx| cx.complete(OutletId::new(0)));
      },
      | "completeStageAction" => {
        interp.with_stage_context(1, |cx| cx.complete_stage());
      },
      | "failStageAction" => {
        interp.with_stage_context(1, |cx| cx.fail_stage(StreamError::from_message("stage-fail")));
      },
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }

    let stage = interp.stage(1);
    let counter = stage.shutdown_counter();
    let in_port = interp.port_state(0);
    let out_port = interp.port_state(1);

    assert_eq!(stage.is_started(), row.started, "{run_name} step {idx} ({}) started", row.action);
    assert_eq!(stage.pre_start_count(), row.pre_start_count, "{run_name} step {idx} ({}) preStartCount", row.action);
    assert_eq!(pre.load(Ordering::SeqCst), row.pre_start_count, "{run_name} step {idx} ({}) pre_hits", row.action);
    assert_eq!(in_port.in_closed, row.in_port_closed, "{run_name} step {idx} ({}) inPortClosed", row.action);
    assert_eq!(out_port.out_closed, row.out_port_closed, "{run_name} step {idx} ({}) outPortClosed", row.action);
    assert_eq!(out_port.in_failed, row.out_port_failed, "{run_name} step {idx} ({}) outPortFailed", row.action);
    assert_eq!(counter.keep_going, row.keep_going, "{run_name} step {idx} ({}) keepGoing", row.action);

    let next_is_finalize = rows.get(idx + 1).is_some_and(|next| next.action == "finalizeStageAction");
    if !next_is_finalize {
      assert_eq!(stage.is_finalized(), row.finalized, "{run_name} step {idx} ({}) finalized", row.action);
      assert_eq!(stage.post_stop_count(), row.post_stop_count, "{run_name} step {idx} ({}) postStopCount", row.action);
      assert_eq!(post.load(Ordering::SeqCst), row.post_stop_count, "{run_name} step {idx} ({}) post_hits", row.action);
    }
  }
}

#[test]
fn stage_lifecycle_runs_replay_on_interpreter() {
  let traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("stage_lifecycle_traces.json")).expect("decode stage_lifecycle_traces.json");
  assert!(!traces.is_empty());
  for (run_name, rows) in &traces {
    replay_run(run_name, rows);
  }
}

#[test]
fn stage_lifecycle_rejects_broken_modes() {
  // Mutant fixture negative control: replay harness must reject a mutant trace that omits
  // incrementing postStopCount on finalization.
  let mutant_traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("stage_lifecycle_skip_post_stop_traces.json"))
      .expect("decode stage_lifecycle_skip_post_stop_traces.json");
  assert!(!mutant_traces.is_empty());
  for (run_name, rows) in &mutant_traces {
    assert!(
      std::panic::catch_unwind(|| replay_run(run_name, rows)).is_err(),
      "{run_name}: replay harness must reject skip_post_stop mutant trace"
    );
  }

  // Negative control 1 (bugDoublePreStartTest): calling init() twice never runs preStart twice.
  let (mut interp, pre, post) = make_middle_stage_interpreter();
  interp.init();
  interp.init();
  assert_eq!(pre.load(Ordering::SeqCst), 1);
  assert_eq!(interp.stage(1).pre_start_count(), 1);

  // Negative control 2 (bugFinalizeWhileKeepGoingTest): stage stays unfinalized while
  // keep_going=true.
  interp.with_stage_context(1, |cx| cx.set_keep_going(true));
  interp.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None));
  interp.with_stage_context(1, |cx| cx.complete(OutletId::new(0)));
  assert!(!interp.stage(1).is_finalized());
  assert_eq!(post.load(Ordering::SeqCst), 0);

  // Negative control 3 (bugDoublePostStopTest): clearing keep_going twice only runs postStop once,
  // and with_stage_context on a finalized stage is rejected (returns None).
  assert!(interp.with_stage_context(1, |cx| cx.set_keep_going(false)).is_some());
  assert!(interp.with_stage_context(1, |cx| cx.set_keep_going(true)).is_none());
  assert!(!interp.stage(1).shutdown_counter().keep_going);
  assert_eq!(post.load(Ordering::SeqCst), 1);
  assert_eq!(interp.stage(1).post_stop_count(), 1);

  // Negative control 4 (EARS-SSL-005): execute before init() dispatches zero events.
  let (mut uninit, _, _) = make_middle_stage_interpreter();
  uninit.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None));
  assert_eq!(uninit.execute(4), 0, "must not dispatch events before init()");

  // Stage 2 EmittingCompletion witnesses & negative controls (SCN-SSL-005, SCN-SSL-006).
  let (mut emit_interp, _, emit_post) = make_middle_stage_interpreter();
  emit_interp.init();
  emit_interp.with_stage_context(1, |cx| {
    cx.emit(OutletId::new(0), 77_i32).unwrap();
    cx.complete_stage();
  });
  assert!(emit_interp.stage(1).emitting_state(0).pending_emit);
  assert!(emit_interp.stage(1).emitting_state(0).deferred_complete);
  assert!(!emit_interp.stage(1).is_finalized());
  emit_interp.with_stage_context(2, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  emit_interp.execute(8);
  assert!(emit_interp.stage(1).is_finalized());
  assert_eq!(emit_post.load(Ordering::SeqCst), 1);

  let (mut fail_emit, _, fail_post) = make_middle_stage_interpreter();
  fail_emit.init();
  fail_emit.with_stage_context(1, |cx| {
    cx.emit(OutletId::new(0), 88_i32).unwrap();
    cx.fail_stage(StreamError::from_message("abort-emit"));
  });
  assert!(!fail_emit.stage(1).emitting_state(0).pending_emit);
  assert!(fail_emit.stage(1).is_finalized());
  assert_eq!(fail_post.load(Ordering::SeqCst), 1);
}
