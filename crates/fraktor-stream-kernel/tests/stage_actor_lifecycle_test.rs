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

//! The stage actor's lifetime: stopping the stage releases the behaviour and the queued messages
//! (`afterPostStop`), and a queued message whose `Drop` tells the stage actor again does not
//! re-enter the queue's lock (#1898).

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod test_system;

  pub(super) use test_system::TestSystem;
}

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex, Weak,
};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::{StageActorReceive, StreamSupervisor},
};
use support::TestSystem;

const LIMIT: usize = 1_000;

struct Upstream;

impl OutHandler for Upstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Ignore;

impl InHandler for Ignore {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// A queued message that holds a token and, when dropped, tells the stage actor again.
struct TellOnDrop {
  _token: Arc<()>,
  target: ActorRef,
  told: Arc<AtomicUsize>,
}

impl Drop for TellOnDrop {
  fn drop(&mut self) {
    self.told.fetch_add(1, Ordering::SeqCst);
    self.target.tell("re-entrant", self.target.no_sender());
  }
}

fn interpreter(supervisor: &StreamSupervisor, behaviour_token: Arc<()>) -> (GraphInterpreter, ActorRef) {
  let mut upstream = StageLogic::new(vec![], vec![0]);
  upstream.set_out_handler(0, Box::new(Upstream));
  let mut stage = StageLogic::new(vec![0], vec![]);
  stage.set_in_handler(0, Box::new(Ignore));
  stage.set_pre_start(move |cx| {
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
    cx.get_stage_actor(StageActorReceive::new(move |_cx, _sender, _message| {
      let _held = &behaviour_token;
      Ok(())
    }))?;
    Ok(())
  });
  let mut interpreter = GraphInterpreter::new(vec![upstream, stage], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
    .with_supervisor(supervisor.clone());
  interpreter.init();
  interpreter.execute(LIMIT);
  let reference =
    interpreter.with_stage_context(1, |cx| cx.stage_actor().expect("stage actor").actor_ref()).expect("active stage");
  (interpreter, reference)
}

#[test]
fn stopping_the_stage_releases_the_behaviour_and_the_queued_messages() {
  let (_system, supervisor) = TestSystem::start("StageActorLifecycle-release");
  let behaviour_token = Arc::new(());
  let behaviour_weak: Weak<()> = Arc::downgrade(&behaviour_token);
  let (mut interpreter, stage_ref) = interpreter(&supervisor, behaviour_token);
  let message_token = Arc::new(());
  let message_weak: Weak<()> = Arc::downgrade(&message_token);
  let told = Arc::new(AtomicUsize::new(0));
  stage_ref
    .tell(TellOnDrop { _token: message_token, target: stage_ref.clone(), told: told.clone() }, stage_ref.no_sender());
  assert_eq!(interpreter.async_inputs().len(), 1, "the message waits for the drain");

  interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
  interpreter.execute(LIMIT);

  assert!(interpreter.stage(1).is_finalized(), "the stage completed");
  assert!(message_weak.upgrade().is_none(), "the queued message was dropped unhandled");
  assert!(behaviour_weak.upgrade().is_none(), "the behaviour was released at the stop");
  assert_eq!(told.load(Ordering::SeqCst), 1, "the queued message's Drop ran once");
  assert!(interpreter.async_inputs().is_empty(), "no drain is left for the stopped stage");
}

#[test]
fn dropping_the_interpreter_releases_the_stage_actor_without_a_stop() {
  let (system, supervisor) = TestSystem::start("StageActorLifecycle-drop");
  let behaviour_token = Arc::new(());
  let behaviour_weak: Weak<()> = Arc::downgrade(&behaviour_token);
  let (interpreter, stage_ref) = interpreter(&supervisor, behaviour_token);
  drop(interpreter);
  assert!(behaviour_weak.upgrade().is_none(), "dropping the interpreter releases the behaviour");
  assert!(
    system.is_actor_terminated(&stage_ref),
    "dropping the interpreter removes the stage actor's function reference"
  );
}

#[test]
fn eager_callbacks_and_lazy_drains_share_the_interpreter_fifo() {
  let (_system, supervisor) = TestSystem::start("StageActorLifecycle-fifo");
  let log = Arc::new(Mutex::new(Vec::new()));
  let mut upstream = StageLogic::new(vec![], vec![0]);
  upstream.set_out_handler(0, Box::new(Upstream));
  let callback_log = log.clone();
  let callback = upstream.async_callback(move |_, value: i32| {
    callback_log.lock().expect("callback log").push(value);
    Ok(())
  });
  let eager_log = log.clone();
  let eager = upstream
    .eager_stage_actor(
      &supervisor,
      StageActorReceive::new(move |_, _, message| {
        eager_log.lock().expect("eager log").push(*message.downcast_ref::<i32>().expect("eager message"));
        Ok(())
      }),
    )
    .expect("eager actor");
  eager.tell(1_i32, eager.no_sender());

  let mut downstream = StageLogic::new(vec![0], vec![]);
  downstream.set_in_handler(0, Box::new(Ignore));
  let mut interpreter =
    GraphInterpreter::new(vec![upstream, downstream], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
      .with_supervisor(supervisor.with_drain_batch(1));
  assert!(log.lock().expect("log").is_empty());
  interpreter.init();
  let lazy_log = log.clone();
  let lazy = interpreter
    .with_stage_context(1, |cx| {
      cx.get_stage_actor(StageActorReceive::new(move |_, _, message| {
        lazy_log.lock().expect("lazy log").push(*message.downcast_ref::<i32>().expect("lazy message"));
        Ok(())
      }))
    })
    .expect("active stage")
    .expect("lazy actor");

  lazy.tell(2_i32, lazy.no_sender());
  callback.invoke(3);
  lazy.tell(5_i32, lazy.no_sender());
  eager.tell(4_i32, eager.no_sender());

  assert_eq!(interpreter.run_async_inputs(usize::MAX, LIMIT), 5);
  assert_eq!(*log.lock().expect("log"), [1, 2, 3, 4, 5]);
}
