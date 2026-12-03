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

// #708: replays `specs/terminate_from_receive.qnt` traces (written by
// scripts/terminate_from_receive_traces.py). An actor calls `terminate()` on
// the system it shares with the test from its `receive`, while the test
// drives the system through a `WeakActorSystem`. Pekko's `terminate()` only
// starts the end (`ActorSystem.scala:1120-1148`), so the observer sees the
// `receive` return, then the actor's `postStop`, then `whenTerminated`
// complete once. Each state of the trace is what had happened by then, so
// each is a prefix of what the replay records.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor::kernel::actor_system::ActorSystem;
use fraktor_actor::kernel::message::Message;
use serde::Deserialize;

type Log = Arc<Mutex<Vec<String>>>;

fn record(log: &Log, entry: &str) {
  log.lock().unwrap().push(entry.to_string());
}

#[derive(Deserialize)]
struct State {
  log: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  terminate_from_receive_test: Vec<State>,
}

fn traces() -> Traces {
  itf::from_str(include_str!("terminate_from_receive_traces.json")).expect("decode the terminate from receive traces")
}

/// Records each completion of `whenTerminated` it is woken for.
struct RecordsCompletion(Log);

impl Wake for RecordsCompletion {
  fn wake(self: Arc<Self>) {
    record(&self.0, "terminated");
  }
}

/// Calls `terminate()` on the shared system from its `receive`.
struct TerminatesFromReceive {
  system: Arc<Mutex<Option<ActorSystem>>>,
  log: Log,
}

impl Actor for TerminatesFromReceive {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {
    record(&self.log, "receive");
    let future = self.system.lock().unwrap().as_mut().expect("the shared system").terminate();
    record(&self.log, if future.is_completed() { "terminate:completed" } else { "terminate:pending" });
    record(&self.log, "receiveReturns");
  }

  fn post_stop(&mut self) {
    record(&self.log, "postStop");
  }
}

#[test]
fn terminate_from_receive_replay() {
  let states = traces().terminate_from_receive_test;
  let log: Log = Log::default();
  let shared: Arc<Mutex<Option<ActorSystem>>> =
    Arc::new(Mutex::new(Some(ActorSystem::new("TerminateFromReceiveReplay", Arc::new(ChannelBoundary::new())))));
  let (weak, future, dead_letters, actor) = {
    let mut guard = shared.lock().unwrap();
    let system = guard.as_mut().expect("the shared system");
    let props = Props::new({
      let shared = Arc::clone(&shared);
      let log = log.clone();
      move || TerminatesFromReceive { system: Arc::clone(&shared), log: log.clone() }
    });
    let actor = system.actor_of(props);
    (system.downgrade(), system.when_terminated(), system.dead_letters(), actor)
  };
  let waker = Waker::from(Arc::new(RecordsCompletion(log.clone())));
  let mut polled = future.clone();
  weak.run_until_idle();
  assert!(matches!(Pin::new(&mut polled).poll(&mut Context::from_waker(&waker)), Poll::Pending));

  actor.tell("terminate", dead_letters);
  weak.run_until_idle();

  let seen = log.lock().unwrap().clone();
  for state in &states {
    assert!(seen.starts_with(&state.log), "the trace state {:?} is not what happened first: {seen:?}", state.log);
  }
  assert_eq!(seen, states.last().expect("the run has states").log);
  assert!(future.is_completed());
  let system = shared.lock().unwrap().take();
  drop(system);
}
