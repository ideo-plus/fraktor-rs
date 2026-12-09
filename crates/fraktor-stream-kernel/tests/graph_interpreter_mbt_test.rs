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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ExpectedInterpreter {
  stage0_started: bool,
  stage1_started: bool,
  stage0_finalized: bool,
  stage1_finalized: bool,
  is_suspended: bool,
  is_completed: bool,
  is_finished: bool,
  received_len: usize,
  completed_hits: usize,
  failed_hits: usize,
  cancelled_hits: usize,
}

struct InterpreterMbtDriver {
  interp: GraphInterpreter,
  cancelled: Arc<AtomicUsize>,
  pulls: Arc<AtomicUsize>,
  received: Arc<Mutex<Vec<i32>>>,
  failed: Arc<AtomicUsize>,
  completed: Arc<AtomicUsize>,
}

impl InterpreterMbtDriver {
  fn new(fail_stage0_on_push: bool, chase_limit: Option<u32>) -> Self {
    let (mut interp, cancelled, pulls, received, failed, completed) = make_two_stage_pipeline(fail_stage0_on_push);
    if let Some(limit) = chase_limit {
      interp = interp.with_chase_limit(limit);
    }
    Self { interp, cancelled, pulls, received, failed, completed }
  }

  fn assert_matches(&self, step: &str, expected: ExpectedInterpreter) {
    let actual = ExpectedInterpreter {
      stage0_started: self.interp.stage(1).is_started(),
      stage1_started: self.interp.stage(2).is_started(),
      stage0_finalized: self.interp.stage(1).is_finalized(),
      stage1_finalized: self.interp.stage(2).is_finalized(),
      is_suspended: self.interp.is_suspended(),
      is_completed: self.interp.is_completed(),
      is_finished: self.interp.is_finished(),
      received_len: self.received.lock().unwrap().len(),
      completed_hits: self.completed.load(Ordering::SeqCst),
      failed_hits: self.failed.load(Ordering::SeqCst),
      cancelled_hits: self.cancelled.load(Ordering::SeqCst),
    };
    assert_eq!(actual, expected, "MBT model mismatch at step '{step}'");
    assert_eq!(self.interp.active_stage(), None, "active_stage must be None at idle step '{step}'");
  }
}

struct ChasedPushThenCompleteSource;
impl OutHandler for ChasedPushThenCompleteSource {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    // Runs inside execute(event_limit >= 2) while chase_budget > 0:
    // push claims chased_push, then complete aborts chased_push and re-enqueues.
    cx.push(OutletId::new(0), 11_i32).map_err(|_| StreamError::from_message("push failed"))?;
    cx.complete(OutletId::new(0));
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    Ok(())
  }
}

#[test]
fn graph_interpreter_runs_replay() {
  // Witness 1 (SCN-SGI-001): eventLimitSuspendsAndResumesFairlyTest — step-by-step model match.
  let mut d1 = InterpreterMbtDriver::new(false, Some(0));
  let mut exp1 = ExpectedInterpreter {
    stage0_started: false,
    stage1_started: false,
    stage0_finalized: false,
    stage1_finalized: false,
    is_suspended: false,
    is_completed: false,
    is_finished: false,
    received_len: 0,
    completed_hits: 0,
    failed_hits: 0,
    cancelled_hits: 0,
  };
  d1.assert_matches("w1:init", exp1);
  d1.interp.init();
  exp1.stage0_started = true;
  exp1.stage1_started = true;
  d1.assert_matches("w1:after-init", exp1);

  d1.interp.with_stage_context(3, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  exp1.is_suspended = true;
  d1.assert_matches("w1:enqueue-pull", exp1);

  assert_eq!(d1.interp.execute(1), 1);
  assert_eq!(d1.pulls.load(Ordering::SeqCst), 0);
  d1.assert_matches("w1:execute-limit-1-suspended", exp1);

  d1.interp.execute(8);
  exp1.is_suspended = false;
  assert_eq!(d1.pulls.load(Ordering::SeqCst), 1);
  d1.assert_matches("w1:resume-drain-pull", exp1);

  d1.interp.with_stage_context(0, |cx| cx.push(OutletId::new(0), 7_i32)).unwrap().unwrap();
  exp1.is_suspended = true;
  d1.assert_matches("w1:enqueue-push", exp1);

  d1.interp.execute(8);
  exp1.is_suspended = false;
  exp1.received_len = 1;
  d1.assert_matches("w1:drain-push", exp1);
  assert_eq!(*d1.received.lock().unwrap(), vec![7_i32]);

  // Witness 2 (SCN-SGI-002): chasedTerminalReenqueuesSafelyTest — real in-handler chasedPush abort.
  let received2 = Arc::new(Mutex::new(Vec::new()));
  let failed2 = Arc::new(AtomicUsize::new(0));
  let completed2 = Arc::new(AtomicUsize::new(0));
  let mut src2 = StageLogic::new(vec![], vec![0]);
  src2.set_out_handler(0, Box::new(ChasedPushThenCompleteSource));
  let mut sink2 = StageLogic::new(vec![0], vec![]);
  sink2.set_in_handler(
    0,
    Box::new(SinkIn { received: received2.clone(), failed: failed2.clone(), completed: completed2.clone() }),
  );
  let mut interp2 = GraphInterpreter::new(vec![src2, sink2], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  interp2.init();
  interp2.with_stage_context(1, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  // First execute(2): 1st dequeue runs on_pull (push chases, complete aborts chase & re-enqueues),
  // 2nd dequeue delivers the pushed element and re-enqueues the terminal complete.
  assert_eq!(interp2.execute(2), 2);
  assert_eq!(*received2.lock().unwrap(), vec![11_i32]);
  assert_eq!(completed2.load(Ordering::SeqCst), 0);
  assert!(interp2.is_suspended());
  // Next execute delivers the re-enqueued terminal complete.
  assert_eq!(interp2.execute(1), 1);
  assert_eq!(completed2.load(Ordering::SeqCst), 1);
  assert!(!interp2.is_suspended());
  assert!(interp2.is_completed());

  // Witness 3 (SCN-SGI-003): handlerFailureAbortsChaseAndPropagatesTest — step-by-step match.
  let mut d3 = InterpreterMbtDriver::new(true, None);
  let mut exp3 = ExpectedInterpreter {
    stage0_started: false,
    stage1_started: false,
    stage0_finalized: false,
    stage1_finalized: false,
    is_suspended: false,
    is_completed: false,
    is_finished: false,
    received_len: 0,
    completed_hits: 0,
    failed_hits: 0,
    cancelled_hits: 0,
  };
  d3.interp.init();
  exp3.stage0_started = true;
  exp3.stage1_started = true;
  d3.assert_matches("w3:init", exp3);
  d3.interp.with_stage_context(3, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  d3.interp.execute(8);
  d3.assert_matches("w3:pulled", exp3);
  d3.interp.with_stage_context(0, |cx| cx.push(OutletId::new(0), 99_i32)).unwrap().unwrap();
  d3.interp.execute(16);
  exp3.stage0_finalized = true;
  exp3.stage1_finalized = true;
  exp3.is_completed = true;
  exp3.received_len = 1;
  exp3.failed_hits = 1;
  exp3.cancelled_hits = 1;
  d3.assert_matches("w3:failure-propagated", exp3);

  // Witness 3b (SCN-SGI-003): predecessor chases pull on an unrelated connection AND push to
  // FailingIn; FailingIn fails -> interpreter-wide chase abort must NOT execute the unrelated
  // chased pull in the same chase phase and must re-enqueue it onto the FIFO queue.
  struct PushAndChaseOtherPullIn;
  impl InHandler for PushAndChaseOtherPullIn {
    fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      let elem = cx.grab::<i32>(InletId::new(0))?;
      cx.pull(InletId::new(1)).map_err(|_| StreamError::from_message("other pull failed"))?;
      cx.push(OutletId::new(0), elem).map_err(|_| StreamError::from_message("forward push failed"))
    }

    fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      Ok(())
    }

    fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
      cx.fail_stage(error);
      Ok(())
    }
  }
  struct NoopIn;
  impl InHandler for NoopIn {
    fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      Ok(())
    }

    fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      Ok(())
    }

    fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
      Ok(())
    }
  }
  let other_pulls = Arc::new(AtomicUsize::new(0));
  let other_cancelled = Arc::new(AtomicUsize::new(0));
  let main_pulls = Arc::new(AtomicUsize::new(0));
  let main_cancelled = Arc::new(AtomicUsize::new(0));
  let mut src_main = StageLogic::new(vec![], vec![0]);
  src_main.set_out_handler(0, Box::new(SourceOut { cancelled: main_cancelled, pulls: main_pulls }));
  let mut src_other = StageLogic::new(vec![], vec![1]);
  src_other.set_out_handler(0, Box::new(SourceOut { cancelled: other_cancelled, pulls: other_pulls.clone() }));
  let mut mid3b = StageLogic::new(vec![0, 1], vec![2]);
  mid3b.set_in_handler(0, Box::new(PushAndChaseOtherPullIn));
  mid3b.set_in_handler(1, Box::new(NoopIn));
  mid3b.set_out_handler(0, Box::new(PassThroughOut));
  let mut fail3b = StageLogic::new(vec![2], vec![3]);
  fail3b.set_in_handler(0, Box::new(FailingIn(true)));
  fail3b.set_out_handler(0, Box::new(PassThroughOut));
  let rec3b = Arc::new(Mutex::new(Vec::new()));
  let fail3b_hits = Arc::new(AtomicUsize::new(0));
  let comp3b_hits = Arc::new(AtomicUsize::new(0));
  let mut sink3b = StageLogic::new(vec![3], vec![]);
  sink3b.set_in_handler(0, Box::new(SinkIn { received: rec3b, failed: fail3b_hits.clone(), completed: comp3b_hits }));
  let mut interp3b = GraphInterpreter::new(
    vec![src_main, src_other, mid3b, fail3b, sink3b],
    vec![
      Connection::new(Some((0, 0)), Some((2, 0))),
      Connection::new(Some((1, 0)), Some((2, 1))),
      Connection::new(Some((2, 0)), Some((3, 0))),
      Connection::new(Some((3, 0)), Some((4, 0))),
    ],
  );
  interp3b.init();
  interp3b.with_stage_context(4, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  interp3b.execute(8);
  assert_eq!(other_pulls.load(Ordering::SeqCst), 0);
  interp3b.with_stage_context(0, |cx| cx.push(OutletId::new(0), 55_i32)).unwrap().unwrap();
  assert_eq!(interp3b.execute(3), 3);
  assert_eq!(other_pulls.load(Ordering::SeqCst), 0, "aborted chased pull must not run in same chase");
  assert!(interp3b.is_suspended(), "re-enqueued chased pull must remain queued");
  interp3b.execute(8);
  assert_eq!(other_pulls.load(Ordering::SeqCst), 1, "re-enqueued chased pull must be delivered via queue");
  assert_eq!(fail3b_hits.load(Ordering::SeqCst), 1);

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
  let mut d6 = InterpreterMbtDriver::new(false, None);
  let mut exp6 = ExpectedInterpreter {
    stage0_started: true,
    stage1_started: true,
    stage0_finalized: false,
    stage1_finalized: false,
    is_suspended: false,
    is_completed: false,
    is_finished: false,
    received_len: 0,
    completed_hits: 0,
    failed_hits: 0,
    cancelled_hits: 0,
  };
  d6.interp.init();
  d6.assert_matches("w6:init", exp6);
  let mut stage_err = StageLogic::new(vec![], vec![]);
  stage_err.set_post_stop_fallible(|| Err(StreamError::from_message("post-stop-err")));
  let mut interp_ps = GraphInterpreter::new(vec![stage_err], vec![]);
  interp_ps.init();
  assert!(interp_ps.stage(0).post_stop_error_seen());
  assert!(interp_ps.is_completed());

  d6.interp.with_stage_context(3, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  exp6.is_suspended = true;
  d6.assert_matches("w6:suspended-before-finish", exp6);

  d6.interp.finish();
  exp6.stage0_finalized = true;
  exp6.stage1_finalized = true;
  exp6.is_finished = true;
  exp6.is_completed = false;
  d6.assert_matches("w6:finished-not-normally-completed", exp6);
  let snap = d6.interp.to_snapshot();
  assert!(snap.stage_labels.iter().all(|l| l == "<completed>"));
  assert!(d6.interp.connection(0).in_owner().is_none());
  assert!(d6.interp.connection(0).out_owner().is_none());
  assert!(!d6.interp.connection(0).has_any_payload());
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
