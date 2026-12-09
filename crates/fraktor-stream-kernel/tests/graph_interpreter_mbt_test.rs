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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/graph_interpreter.qnt`
//! directly driving `GraphInterpreter`, `EventBudget`, `ChaseBudget`, and `SupervisionDecider`
//! (#1886).

extern crate fraktor_actor;

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
};
use fraktor_stream_kernel_domain::{
  interpreter::{ChaseBudget, EventBudget},
  port::PortChaseState,
  supervision::{SupervisionDirective, SupervisionOutcome},
};

struct PassThroughIn(Arc<AtomicUsize>);
impl InHandler for PassThroughIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<i32>(InletId::new(0))?;
    self.0.fetch_add(1, Ordering::SeqCst);
    cx.push(OutletId::new(0), elem).map_err(|_| StreamError::from_message("push failed"))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}

struct PassThroughOut;
impl OutHandler for PassThroughOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(0), cause);
    Ok(())
  }
}

struct FailingIn(bool);
impl InHandler for FailingIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<i32>(InletId::new(0))?;
    if self.0 {
      cx.push(OutletId::new(0), elem).map_err(|_| StreamError::from_message("push failed"))?;
      return Err(StreamError::from_message("stage-boom"));
    }
    cx.push(OutletId::new(0), elem).map_err(|_| StreamError::from_message("push failed"))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}

struct SinkIn {
  received: Arc<Mutex<Vec<i32>>>,
  failed: Arc<AtomicUsize>,
  completed: Arc<AtomicUsize>,
}

impl InHandler for SinkIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<i32>(InletId::new(0))?;
    self.received.lock().unwrap().push(elem);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.completed.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.failed.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

struct SourceOut {
  cancelled: Arc<AtomicUsize>,
  pulls: Arc<AtomicUsize>,
}

impl OutHandler for SourceOut {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.pulls.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.cancelled.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

type PipelineHarness =
  (GraphInterpreter, Arc<AtomicUsize>, Arc<AtomicUsize>, Arc<Mutex<Vec<i32>>>, Arc<AtomicUsize>, Arc<AtomicUsize>);

fn make_two_stage_pipeline(fail_stage0_on_push: bool) -> PipelineHarness {
  let cancelled = Arc::new(AtomicUsize::new(0));
  let pulls = Arc::new(AtomicUsize::new(0));
  let received = Arc::new(Mutex::new(Vec::new()));
  let failed = Arc::new(AtomicUsize::new(0));
  let completed = Arc::new(AtomicUsize::new(0));
  let pass_hits = Arc::new(AtomicUsize::new(0));

  let mut src = StageLogic::new(vec![], vec![0]);
  src.set_label("source");
  src.set_out_handler(0, Box::new(SourceOut { cancelled: cancelled.clone(), pulls: pulls.clone() }));

  let mut s0 = StageLogic::new(vec![0], vec![1]);
  s0.set_label("stage0");
  if fail_stage0_on_push {
    s0.set_in_handler(0, Box::new(FailingIn(true)));
  } else {
    s0.set_in_handler(0, Box::new(PassThroughIn(pass_hits.clone())));
  }
  s0.set_out_handler(0, Box::new(PassThroughOut));

  let mut s1 = StageLogic::new(vec![1], vec![2]);
  s1.set_label("stage1");
  s1.set_in_handler(0, Box::new(PassThroughIn(pass_hits)));
  s1.set_out_handler(0, Box::new(PassThroughOut));

  let mut sink = StageLogic::new(vec![2], vec![]);
  sink.set_label("sink");
  sink.set_in_handler(
    0,
    Box::new(SinkIn { received: received.clone(), failed: failed.clone(), completed: completed.clone() }),
  );

  let interp = GraphInterpreter::new(
    vec![src, s0, s1, sink],
    vec![
      Connection::new(Some((0, 0)), Some((1, 0))),
      Connection::new(Some((1, 0)), Some((2, 0))),
      Connection::new(Some((2, 0)), Some((3, 0))),
    ],
  );
  (interp, cancelled, pulls, received, failed, completed)
}

#[test]
fn graph_interpreter_runs_replay() {
  // Witness 1 (SCN-SGI-001): eventLimitSuspendsAndResumesFairlyTest
  let (mut interp, _, pulls, received, _, _) = make_two_stage_pipeline(false);
  interp = interp.with_chase_limit(0);
  interp.init();
  assert!(!interp.is_suspended());
  interp.with_stage_context(3, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  assert!(interp.is_suspended());
  // eventLimit = 1 processes only 1 hop and leaves remaining hops suspended.
  assert_eq!(interp.execute(1), 1);
  assert!(interp.is_suspended());
  assert_eq!(pulls.load(Ordering::SeqCst), 0);
  // Resuming with sufficient budget drains fairly to upstream.
  interp.execute(8);
  assert!(!interp.is_suspended());
  assert_eq!(pulls.load(Ordering::SeqCst), 1);
  interp.with_stage_context(0, |cx| cx.push(OutletId::new(0), 7_i32)).unwrap().unwrap();
  interp.execute(8);
  assert_eq!(*received.lock().unwrap(), vec![7_i32]);

  // Witness 2 (SCN-SGI-002): chasedTerminalReenqueuesSafelyTest
  let (mut interp2, _, _, received2, _, completed2) = make_two_stage_pipeline(false);
  interp2.init();
  interp2.with_stage_context(3, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  interp2.execute(8);
  interp2.with_stage_context(0, |cx| {
    cx.push(OutletId::new(0), 11_i32).unwrap();
    cx.complete(OutletId::new(0));
  });
  interp2.execute(16);
  assert_eq!(*received2.lock().unwrap(), vec![11_i32]);
  assert_eq!(completed2.load(Ordering::SeqCst), 1);
  assert!(interp2.is_completed());

  // Witness 3 (SCN-SGI-003): handlerFailureAbortsChaseAndPropagatesTest
  let (mut interp3, cancelled3, _, _, failed3, _) = make_two_stage_pipeline(true);
  interp3.init();
  interp3.with_stage_context(3, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  interp3.execute(8);
  interp3.with_stage_context(0, |cx| cx.push(OutletId::new(0), 99_i32)).unwrap().unwrap();
  interp3.execute(16);
  assert_eq!(cancelled3.load(Ordering::SeqCst), 1);
  assert_eq!(failed3.load(Ordering::SeqCst), 1);
  assert!(interp3.stage(1).is_finalized());
  assert!(interp3.stage(2).is_finalized());
  assert!(interp3.is_completed());

  // Witness 4 (SCN-SGI-004): supervisionResumeRestartStopTest
  let err = StreamError::from_message("op-err");
  assert_eq!(SupervisionDecider::resuming().resolve_outcome(&err), SupervisionOutcome::DropAndPull);
  assert_eq!(SupervisionDecider::restarting().resolve_outcome(&err), SupervisionOutcome::ResetAndPull);
  assert_eq!(SupervisionDecider::stopping().resolve_outcome(&err), SupervisionOutcome::FailStage);

  // Witness 5 (SCN-SGI-005): orderedInitAndCascadingFinalizationTest
  let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let mut z0 = StageLogic::new(vec![], vec![]);
  let o1 = order.clone();
  z0.set_pre_start(move |_| {
    o1.lock().unwrap().push("start-0");
    Ok(())
  });
  let o2 = order.clone();
  z0.set_post_stop(move || o2.lock().unwrap().push("stop-0"));
  let mut z1 = StageLogic::new(vec![], vec![]);
  let o3 = order.clone();
  z1.set_pre_start(move |_| {
    o3.lock().unwrap().push("start-1");
    Ok(())
  });
  let o4 = order.clone();
  z1.set_post_stop(move || o4.lock().unwrap().push("stop-1"));
  let mut interp5 = GraphInterpreter::new(vec![z0, z1], vec![]);
  interp5.init();
  assert_eq!(*order.lock().unwrap(), vec!["start-0", "stop-0", "start-1", "stop-1"]);
  assert!(interp5.is_completed());

  // Witness 6 (SCN-SGI-006): postStopFailureIsolatedAndFinishReleasesAllTest
  let (mut interp6, _, _, _, _, _) = make_two_stage_pipeline(false);
  interp6.init();
  let mut stage_err = StageLogic::new(vec![], vec![]);
  stage_err.set_post_stop_fallible(|| Err(StreamError::from_message("post-stop-err")));
  let mut interp_ps = GraphInterpreter::new(vec![stage_err], vec![]);
  interp_ps.init();
  assert!(interp_ps.stage(0).post_stop_error_seen());
  assert!(interp_ps.is_completed());

  interp6.with_stage_context(3, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  interp6.finish();
  assert!(interp6.is_finished());
  assert!(interp6.is_completed());
  assert_eq!(interp6.active_stage(), None);
  let snap = interp6.to_snapshot();
  assert!(snap.stage_labels.iter().all(|l| l == "<completed>"));
  assert!(interp6.connection(0).in_owner().is_none());
  assert!(interp6.connection(0).out_owner().is_none());
  assert!(!interp6.connection(0).has_any_payload());
}

#[test]
fn graph_interpreter_rejects_broken_modes() {
  // Negative control 1 (bugExceedEventLimitTest): EventBudget rejects consumption past limit.
  let b0 = EventBudget::new(2);
  let b1 = b0.consume_one().expect("1st");
  let b2 = b1.consume_one().expect("2nd");
  assert!(b2.consume_one().is_none(), "must never exceed eventLimit");

  // Negative control 2 (bugExceedChaseLimitTest): ChaseBudget caps at min(chase_limit, remaining).
  let cb = ChaseBudget::new(0, 10);
  assert!(cb.try_consume().is_none(), "fuzzing mode chase_limit=0 must never chase");
  let cb2 = ChaseBudget::new(16, 1);
  assert!(cb2.try_consume().unwrap().try_consume().is_none());

  // Negative control 3 (bugLoseChasedTerminalTest): complete/fail/cancel on chased slot
  // re-enqueues.
  let cs = PortChaseState::new().pull_in_chased().unwrap().state;
  let cancel_tr = cs.cancel_in_with_chase();
  assert!(!cancel_tr.state.chased_pull && cancel_tr.enqueue);

  // Negative control 4 (bugFailWithoutAbortChaseTest): abort() zeroes remaining chase budget.
  let aborted = ChaseBudget::new(16, 16).abort();
  assert_eq!(aborted.remaining, 0);
  assert!(aborted.try_consume().is_none());

  // Negative control 5 (bugResumeClosesStageTest): Resume resolves to DropAndPull, never FailStage.
  assert_eq!(SupervisionOutcome::resolve(SupervisionDirective::Resume), SupervisionOutcome::DropAndPull);
  assert_ne!(SupervisionOutcome::resolve(SupervisionDirective::Resume), SupervisionOutcome::FailStage);

  // Negative control 6 (bugConcurrentHandlersInIslandTest): active_stage is None when idle.
  let (mut interp, _, _, _, _, _) = make_two_stage_pipeline(false);
  interp.init();
  assert_eq!(interp.active_stage(), None);

  // Negative control 7 (bugFinalizeUnstartedStageTest): unstarted stage is never finalized.
  let (unstarted, _, _, _, _, _) = make_two_stage_pipeline(false);
  assert!(!unstarted.stage(0).is_started());
  assert!(!unstarted.stage(0).is_finalized());

  // Negative control 8 (bugAbortOnPostStopFailureTest): postStop panic is isolated and finish
  // completes.
  let mut panicking = StageLogic::new(vec![], vec![]);
  panicking.set_post_stop(|| panic!("boom in postStop"));
  let mut ok_stage = StageLogic::new(vec![], vec![]);
  let post_ran = Arc::new(AtomicUsize::new(0));
  let post_clone = post_ran.clone();
  ok_stage.set_post_stop(move || {
    post_clone.fetch_add(1, Ordering::SeqCst);
  });
  let mut interp_panic = GraphInterpreter::new(vec![panicking, ok_stage], vec![]);
  interp_panic.init();
  assert!(interp_panic.stage(0).post_stop_error_seen());
  assert_eq!(post_ran.load(Ordering::SeqCst), 1);
  assert!(interp_panic.is_completed());

  // Negative control 9 (bugCompletedWhileSuspendedTest): is_completed is false while suspended.
  let (mut susp, _, _, _, _, _) = make_two_stage_pipeline(false);
  susp = susp.with_chase_limit(0);
  susp.init();
  susp.with_stage_context(3, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  assert!(susp.is_suspended());
  assert!(!susp.is_completed());
}
