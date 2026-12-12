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

//! Port of Pekko v2.0.0 `ForkJoinPoolStarvationSpec.scala:24–80`.
//! The test thread submits each ping from outside the dedicated dispatcher.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const DISPATCHER: &str = "actorhang.task-dispatcher";
const ITERATIONS: usize = 1_000;
const EXPECT_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Default)]
struct StartGate {
  open: Mutex<bool>,
  changed: Condvar,
}

impl StartGate {
  fn wait(&self) {
    let open = self.open.lock().unwrap();
    let (open, _) = self.changed.wait_timeout_while(open, timeout(), |open| !*open).unwrap();
    assert!(*open, "both busy actors start on the two workers");
  }

  fn open(&self) {
    *self.open.lock().unwrap() = true;
    self.changed.notify_all();
  }
}

struct Start {
  ready: Sender<()>,
  gate: Arc<StartGate>,
}

struct Tick;

struct SelfBusyActor(Arc<AtomicUsize>);

impl Actor for SelfBusyActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(start) = message.downcast_ref::<Start>() {
      start.ready.send(()).unwrap();
      start.gate.wait();
    } else if message.is::<Tick>() {
      self.0.fetch_add(1, Ordering::Relaxed);
    }
    let own = context.self_ref();
    own.tell(Tick, own.no_sender());
    Ok(())
  }
}

struct Ping {
  sequence: usize,
  reply: Sender<usize>,
}

struct InnocentActor;

impl Actor for InnocentActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let ping = message.downcast_ref::<Ping>().expect("an external ping");
    ping.reply.send(ping.sequence).unwrap();
    Ok(())
  }
}

fn timeout() -> Duration {
  TestTimeFactor::from_env().dilated(EXPECT_TIMEOUT)
}

#[test]
fn external_submission_progresses_under_continuous_local_traffic() {
  let default = ForkJoinExecutorFactory::new(NonZeroUsize::MIN);
  let dedicated = ForkJoinExecutorFactory::new(NonZeroUsize::new(2).unwrap());
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(default), Throughput::new(5))
    .with_executor(DISPATCHER, Arc::new(dedicated), Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("ForkJoinStarvation", Arc::new(ChannelBoundary::new()), setup);
  let innocent = system.actor_of(Props::new(|| InnocentActor).with_dispatcher(DISPATCHER));
  let external = system.dead_letters();
  let gate = Arc::new(StartGate::default());
  let (ready, started) = channel();
  let busy: Vec<_> = (0..2)
    .map(|_| {
      let ticks = Arc::new(AtomicUsize::new(0));
      let count = Arc::clone(&ticks);
      let actor = system.actor_of(Props::new(move || SelfBusyActor(Arc::clone(&count))).with_dispatcher(DISPATCHER));
      (actor, ticks)
    })
    .collect();
  for (actor, _) in &busy {
    actor.tell(Start { ready: ready.clone(), gate: Arc::clone(&gate) }, external.clone());
  }
  for received in 0..busy.len() {
    started.recv_timeout(timeout()).unwrap_or_else(|error| panic!("only {received} busy actors started: {error}"));
  }
  gate.open();
  let (reply, answered) = channel();
  let before: Vec<_> = busy.iter().map(|(_, ticks)| ticks.load(Ordering::Relaxed)).collect();
  for sequence in 0..ITERATIONS {
    innocent.tell(Ping { sequence, reply: reply.clone() }, external.clone());
    assert_eq!(answered.recv_timeout(timeout()).expect("external ping starved"), sequence);
  }
  for ((actor, ticks), observed) in busy.iter().zip(before) {
    assert!(ticks.load(Ordering::Relaxed) > observed, "both busy actors continued to resubmit");
    system.stop(actor);
  }
  system.stop(&innocent);
}
