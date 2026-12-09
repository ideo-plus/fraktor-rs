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

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc,
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::StageLogic,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ExpectedLifecycle {
  started: bool,
  pre_start_count: usize,
  post_stop_count: usize,
  keep_going: bool,
  finalized: bool,
  active_ports: u32,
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

fn observe(interpreter: &GraphInterpreter) -> ExpectedLifecycle {
  let stage = interpreter.stage(1);
  let counter = stage.shutdown_counter();
  ExpectedLifecycle {
    started: stage.is_started(),
    pre_start_count: stage.pre_start_count(),
    post_stop_count: stage.post_stop_count(),
    keep_going: counter.keep_going,
    finalized: stage.is_finalized(),
    active_ports: counter.active_ports,
  }
}

#[test]
fn stage_lifecycle_runs_replay_on_interpreter() {
  // Witness 1: normalPortCloseFinalizesStageTest (SCN-SSL-001)
  let (mut interp, pre, post) = make_middle_stage_interpreter();
  assert_eq!(
    observe(&interp),
    ExpectedLifecycle {
      started: false,
      pre_start_count: 0,
      post_stop_count: 0,
      keep_going: false,
      finalized: false,
      active_ports: 2,
    }
  );
  interp.init();
  assert_eq!(
    observe(&interp),
    ExpectedLifecycle {
      started: true,
      pre_start_count: 1,
      post_stop_count: 0,
      keep_going: false,
      finalized: false,
      active_ports: 2,
    }
  );
  interp.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None));
  assert_eq!(
    observe(&interp),
    ExpectedLifecycle {
      started: true,
      pre_start_count: 1,
      post_stop_count: 0,
      keep_going: false,
      finalized: false,
      active_ports: 1,
    }
  );
  interp.with_stage_context(1, |cx| cx.complete(OutletId::new(0)));
  assert_eq!(
    observe(&interp),
    ExpectedLifecycle {
      started: true,
      pre_start_count: 1,
      post_stop_count: 1,
      keep_going: false,
      finalized: true,
      active_ports: 0,
    }
  );
  assert_eq!(pre.load(Ordering::SeqCst), 1);
  assert_eq!(post.load(Ordering::SeqCst), 1);

  // Witness 2: keepGoingDelaysFinalizationUntilClearedTest (SCN-SSL-002)
  let (mut interp2, _, post2) = make_middle_stage_interpreter();
  interp2.init();
  interp2.with_stage_context(1, |cx| cx.set_keep_going(true));
  interp2.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None));
  interp2.with_stage_context(1, |cx| cx.complete(OutletId::new(0)));
  assert_eq!(
    observe(&interp2),
    ExpectedLifecycle {
      started: true,
      pre_start_count: 1,
      post_stop_count: 0,
      keep_going: true,
      finalized: false,
      active_ports: 0,
    }
  );
  interp2.with_stage_context(1, |cx| cx.set_keep_going(false));
  assert_eq!(
    observe(&interp2),
    ExpectedLifecycle {
      started: true,
      pre_start_count: 1,
      post_stop_count: 1,
      keep_going: false,
      finalized: true,
      active_ports: 0,
    }
  );
  assert_eq!(post2.load(Ordering::SeqCst), 1);

  // Witness 3: completeStageClosesBothPortsAndFinalizesTest (SCN-SSL-003)
  let (mut interp3, _, post3) = make_middle_stage_interpreter();
  interp3.init();
  interp3.with_stage_context(1, |cx| cx.set_keep_going(true));
  interp3.with_stage_context(1, |cx| cx.complete_stage());
  assert_eq!(
    observe(&interp3),
    ExpectedLifecycle {
      started: true,
      pre_start_count: 1,
      post_stop_count: 1,
      keep_going: false,
      finalized: true,
      active_ports: 0,
    }
  );
  assert_eq!(post3.load(Ordering::SeqCst), 1);

  // Witness 4: failStageClosesBothPortsAndMarksFailedTest (SCN-SSL-004)
  let (mut interp4, _, post4) = make_middle_stage_interpreter();
  interp4.init();
  interp4.with_stage_context(1, |cx| cx.fail_stage(StreamError::from_message("stage-fail")));
  assert_eq!(
    observe(&interp4),
    ExpectedLifecycle {
      started: true,
      pre_start_count: 1,
      post_stop_count: 1,
      keep_going: false,
      finalized: true,
      active_ports: 0,
    }
  );
  assert!(interp4.port_state(1).out_closed && interp4.port_state(1).in_failed);
  assert_eq!(post4.load(Ordering::SeqCst), 1);
}

#[test]
fn stage_lifecycle_rejects_broken_modes() {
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
