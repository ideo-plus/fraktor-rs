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

// #393: replays `specs/fatal_delivery.qnt` traces (written by
// scripts/fatal_delivery_traces.py) against a system whose failure catcher
// lets an actor's panic through. With `jvm-exit-on-fatal-error` on, the
// uncaught handler exits the process (`ActorSystem.scala:891-893`); with it
// off, it terminates the system (`ActorSystem.scala:894-896`), so the actor's
// `postStop` and the termination callback run once and `whenTerminated`
// completes before the failure reaches the caller.
//
// A real boundary's hook ends the process. The hook here records the state
// at the exit and returns, and the replay compares that state with the
// spec's state after the exit, since nothing runs after it in Pekko.

use core::time::Duration;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor::kernel::actor_system::{ActorSystem, FatalErrorSettings, TerminationFuture};
use fraktor_actor::kernel::executor::ShardBoundary;
use fraktor_actor::kernel::message::{Envelope, Message};
use fraktor_actor::kernel::setup::ActorSystemSetup;
use fraktor_actor::kernel::supervision::{FailureCatcher, RunOutcome};
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Step {
  input: String,
  phase: String,
  exits: u32,
  post_stops: u32,
  callbacks: u32,
  completed: bool,
  delivered: u32,
  failure_returned: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  exit_on_test: Vec<Step>,
  exit_off_test: Vec<Step>,
}

fn traces() -> Traces {
  itf::from_str(include_str!("fatal_delivery_traces.json")).expect("decode the fatal delivery traces")
}

/// What the replay counts on the Rust side.
#[derive(Default)]
struct Counts {
  post_stops: AtomicU32,
  callbacks: AtomicU32,
  delivered: AtomicU32,
}

/// The counts and the end of the system, as one observation.
#[derive(Clone, Copy)]
struct Seen {
  post_stops: u32,
  callbacks: u32,
  completed: bool,
  delivered: u32,
}

impl Counts {
  fn seen(&self, future: Option<&TerminationFuture>) -> Seen {
    Seen {
      post_stops: self.post_stops.load(Ordering::SeqCst),
      callbacks: self.callbacks.load(Ordering::SeqCst),
      completed: future.is_some_and(TerminationFuture::is_completed),
      delivered: self.delivered.load(Ordering::SeqCst),
    }
  }
}

struct PassThroughCatcher;

impl FailureCatcher for PassThroughCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    body();
    RunOutcome::Completed
  }
}

/// A standard boundary whose fatal error hook records the state at the exit.
struct ExitRecordingBoundary {
  transport: ChannelBoundary,
  counts: Arc<Counts>,
  future: Mutex<Option<TerminationFuture>>,
  exits: Mutex<Vec<Seen>>,
}

impl ExitRecordingBoundary {
  fn exits(&self) -> Vec<Seen> {
    self.exits.lock().unwrap().clone()
  }
}

impl ShardBoundary for ExitRecordingBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.transport.monotonic_time()
  }

  fn exit_on_fatal_error(&self) {
    let future = self.future.lock().unwrap().clone();
    let seen = self.counts.seen(future.as_ref());
    self.exits.lock().unwrap().push(seen);
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn close(&self) {
    self.transport.close();
  }
}

/// Handles `work`, and fails fatally on `fatal`.
struct Worker {
  counts: Arc<Counts>,
}

impl Actor for Worker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<&'static str>() == Some(&"fatal") {
      panic!("a fatal failure");
    }
    self.counts.delivered.fetch_add(1, Ordering::SeqCst);
  }

  fn post_stop(&mut self) {
    self.counts.post_stops.fetch_add(1, Ordering::SeqCst);
  }
}

fn observe(input: &str, boundary: &ExitRecordingBoundary, future: &TerminationFuture, failure_returned: bool) -> Step {
  let exits = boundary.exits();
  let (phase, seen) = match exits.first() {
    | Some(at_exit) => ("exited", *at_exit),
    | None if future.is_completed() => ("terminated", boundary.counts.seen(Some(future))),
    | None => ("running", boundary.counts.seen(Some(future))),
  };
  Step {
    input: input.to_string(),
    phase: phase.to_string(),
    exits: u32::try_from(exits.len()).expect("a small count"),
    post_stops: seen.post_stops,
    callbacks: seen.callbacks,
    completed: seen.completed,
    delivered: seen.delivered,
    failure_returned,
  }
}

fn replay(steps: Vec<Step>, exit_on: bool, expected_inputs: &[&str]) {
  let inputs: Vec<_> = steps.iter().map(|step| step.input.as_str()).collect();
  assert_eq!(inputs.as_slice(), expected_inputs);

  let counts = Arc::new(Counts::default());
  let boundary = Arc::new(ExitRecordingBoundary {
    transport: ChannelBoundary::new(),
    counts: Arc::clone(&counts),
    future: Mutex::new(None),
    exits: Mutex::new(Vec::new()),
  });
  let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(exit_on));
  let mut system =
    ActorSystem::with_setup_and_failure_catcher("FatalDelivery", boundary.clone(), setup, Arc::new(PassThroughCatcher));
  let worker_counts = Arc::clone(&counts);
  let worker = system.actor_of(Props::new(move || Worker { counts: Arc::clone(&worker_counts) }));
  let callback_counts = Arc::clone(&counts);
  system
    .register_on_termination(move || {
      callback_counts.callbacks.fetch_add(1, Ordering::SeqCst);
    })
    .expect("a running system accepts a termination callback");
  let future = system.when_terminated();
  *boundary.future.lock().unwrap() = Some(future.clone());
  system.run_until_idle();

  let mut failure_returned = false;
  for step in steps {
    let input = step.input.clone();
    match input.as_str() {
      | "ready" => {},
      | "tell" | "late" => {
        worker.tell("work", system.dead_letters());
        system.run_until_idle();
      },
      | "fatal" => {
        worker.tell("fatal", system.dead_letters());
        failure_returned = panic::catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).is_err();
      },
      | other => panic!("unknown fatal delivery input {other}"),
    }
    assert_eq!(observe(&input, &boundary, &future, failure_returned), step, "{input}");
  }
}

#[test]
fn fatal_delivery_replay_exit_on() {
  replay(traces().exit_on_test, true, &["ready", "tell", "fatal"]);
}

#[test]
fn fatal_delivery_replay_exit_off() {
  replay(traces().exit_off_test, false, &["ready", "tell", "fatal", "late"]);
}
