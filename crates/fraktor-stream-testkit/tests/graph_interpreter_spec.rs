// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../impl/fusing/GraphInterpreterSpec.scala` (#1886).

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, ConnectionSnapshotState},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::{GraphInterpreterSpecKit, InterpreterTestEvent};

struct IdentityIn;
impl InHandler for IdentityIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let v = cx.grab::<i32>(InletId::new(0))?;
    cx.push(OutletId::new(0), v).map_err(|_| StreamError::from_message("push failed"))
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

struct IdentityOut;
impl OutHandler for IdentityOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(0), cause);
    Ok(())
  }
}

fn identity_logic(in_c: usize, out_c: usize) -> StageLogic {
  let mut s = StageLogic::new(vec![in_c], vec![out_c]);
  s.set_label("identity");
  s.set_in_handler(0, Box::new(IdentityIn));
  s.set_out_handler(0, Box::new(IdentityOut));
  s
}

#[test]
fn implement_identity_and_chained_identity() {
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![identity_logic(0, 1), identity_logic(1, 2)]);
  assert!(kit.last_events().is_empty());

  kit.request_downstream(3, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);

  kit.push_upstream(0, 1_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("1"))]);
}

#[test]
fn suspend_and_resume_on_event_limit() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let src = GraphInterpreterSpecKit::upstream_probe("source", 0, events.clone());
  let id0 = identity_logic(0, 1);
  let id1 = identity_logic(1, 2);
  let sink = GraphInterpreterSpecKit::downstream_probe::<i32>("sink", 2, events.clone());

  let mut kit = GraphInterpreterSpecKit::uninitialized(
    vec![src, id0, id1, sink],
    vec![
      Connection::new(Some((0, 0)), Some((1, 0))),
      Connection::new(Some((1, 0)), Some((2, 0))),
      Connection::new(Some((2, 0)), Some((3, 0))),
    ],
    events,
  )
  .with_chase_limit(0);
  kit.init();

  kit.request_downstream(3, 1);
  assert!(kit.interpreter().is_suspended());
  kit.step_all();
  assert!(!kit.interpreter().is_suspended());
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("source"))]);
}

#[test]
fn release_all_stage_references_when_finishing_an_active_interpreter() {
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![identity_logic(0, 1)]);
  kit.request_downstream(2, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);

  // Leave an element queued with eventLimit = 0 so finish() must release payloads too.
  kit.push_upstream(0, 1_i32, 0);
  assert!(kit.interpreter().is_suspended());
  assert!(kit.interpreter().connection(0).has_any_payload());

  kit.interpreter_mut().finish();
  assert!(kit.interpreter().is_finished());
  assert!(kit.interpreter().is_completed());
  assert_eq!(kit.interpreter().active_stage(), None);
  for cid in 0..2 {
    let conn = kit.interpreter().connection(cid);
    assert!(conn.in_owner().is_none());
    assert!(conn.out_owner().is_none());
    assert!(!conn.has_any_payload());
  }

  let snap = kit.interpreter().to_snapshot();
  assert!(snap.stage_labels.iter().all(|l| l == "<completed>"));
  assert_eq!(snap.connections.len(), 2);
  for (in_lbl, out_lbl, _) in &snap.connections {
    assert_eq!(in_lbl, "<completed>");
    assert_eq!(out_lbl, "<completed>");
  }
}

#[test]
fn release_references_after_cascading_stage_completion() {
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![identity_logic(0, 1), identity_logic(1, 2)]);
  kit.request_downstream(3, 16);
  kit.clear_events();
  kit.push_upstream(0, 1_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("1"))]);

  kit.complete_upstream(0, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnComplete(String::from("downstream"))]);
  assert!(kit.interpreter().is_completed());
  for cid in 0..3 {
    let conn = kit.interpreter().connection(cid);
    assert!(conn.in_owner().is_none());
    assert!(conn.out_owner().is_none());
    assert!(!conn.has_any_payload());
  }
  let snap = kit.interpreter().to_snapshot();
  assert_eq!(snap.running_stages, 0);
  assert!(snap.connections.iter().all(|(_, _, st)| *st == ConnectionSnapshotState::Closed));
}
