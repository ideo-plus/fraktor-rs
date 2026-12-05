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

//! Integration tests for `RandomRoutingLogic` and `PoolKind::Random`.
//!
//! Mirrors `org.apache.pekko.routing.RandomSpec`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, DeadLetter, PoisonPill, PoolKind, Props, RouterConfig, Terminated,
};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::{Broadcast, RandomRoutingLogic, Routee, RoutingLogic};

fn new_system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

struct IgnoringActor;

impl Actor for IgnoringActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

struct ShutdownRoutee {
  stopped_count: Arc<AtomicUsize>,
}

impl Actor for ShutdownRoutee {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}

  fn post_stop(&mut self) {
    self.stopped_count.fetch_add(1, Ordering::SeqCst);
  }
}

struct TerminationWatcher {
  target: ActorRef,
  terminated: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for TerminationWatcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    context.watch(&self.target);
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.terminated.lock().unwrap().push(terminated.target().clone());
    }
  }
}

struct CountingRoutee {
  counts: Arc<Mutex<BTreeMap<String, usize>>>,
}

impl Actor for CountingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<u32>().is_some() {
      let path = context.self_ref().path().to_string();
      *self.counts.lock().unwrap().entry(path).or_insert(0) += 1;
    }
  }
}

struct RecordingRoutee {
  seen: Arc<Mutex<Vec<(ActorRef, ActorRef, i32)>>>,
}

impl Actor for RecordingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(&value) = message.downcast_ref::<i32>() {
      self.seen.lock().unwrap().push((context.self_ref(), context.sender(), value));
    }
  }
}

struct DeadLetterCollector {
  payloads: Arc<Mutex<Vec<String>>>,
}

impl Actor for DeadLetterCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if let Some(dead_letter) = message.downcast_ref::<DeadLetter>() {
      if let Some(&text) = dead_letter.message().downcast_ref::<&'static str>() {
        self.payloads.lock().unwrap().push(text.to_owned());
      }
    }
  }
}

#[test]
fn random_routing_logic_returns_no_routee_for_empty_slice() {
  let logic = RandomRoutingLogic::new();
  let message = Message::new(1_u32);
  assert_eq!(logic.select(&message, &[]), Routee::NoRoutee);
}

#[test]
fn random_routing_logic_with_seed_is_deterministic_and_selects_valid_routees() {
  let mut system = new_system("RandomLogicSeed");
  let routees: Vec<Routee> = (0..5).map(|_| Routee::ActorRef(system.actor_of(Props::new(|| IgnoringActor)))).collect();
  system.run_until_idle();

  let logic_a = RandomRoutingLogic::with_seed(0x1234_5678_9ABC_DEF0);
  let logic_b = RandomRoutingLogic::with_seed(0x1234_5678_9ABC_DEF0);
  let message = Message::new(42_u32);

  let mut seq_a = Vec::new();
  let mut seq_b = Vec::new();
  for _ in 0..64 {
    let a = logic_a.select(&message, &routees);
    let b = logic_b.select(&message, &routees);
    assert!(routees.contains(&a), "selected routee must come from input slice");
    seq_a.push(a);
    seq_b.push(b);
  }
  assert_eq!(seq_a, seq_b, "identical seeds must produce identical selection sequences");
}

#[test]
fn random_pool_shuts_down_all_routees_on_poison_pill() {
  let mut system = new_system("RandomPoolShutdown");
  let stopped_count = Arc::new(AtomicUsize::new(0));
  let router = system.actor_of(
    Props::new({
      let stopped_count = Arc::clone(&stopped_count);
      move || ShutdownRoutee { stopped_count: Arc::clone(&stopped_count) }
    })
    .with_router(RouterConfig { pool: PoolKind::Random, nr_of_instances: 7, router_dispatcher: None }),
  );

  let terminated = Arc::new(Mutex::new(Vec::new()));
  let _watcher = system.actor_of(Props::new({
    let target = router.clone();
    let terminated = Arc::clone(&terminated);
    move || TerminationWatcher { target: target.clone(), terminated: Arc::clone(&terminated) }
  }));

  system.run_until_idle();
  router.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();

  assert_eq!(stopped_count.load(Ordering::SeqCst), 7, "all 7 routees must stop on router shutdown");
  assert_eq!(*terminated.lock().unwrap(), vec![router], "watcher must observe router termination");
}

#[test]
fn random_pool_distributes_thousand_messages_across_all_ten_routees() {
  let mut system = new_system("RandomPoolDistribution");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let router = system.actor_of(
    Props::new({
      let counts = Arc::clone(&counts);
      move || CountingRoutee { counts: Arc::clone(&counts) }
    })
    .with_router(RouterConfig { pool: PoolKind::Random, nr_of_instances: 10, router_dispatcher: None }),
  );

  let dead_letters = system.dead_letters();
  for i in 0..1000_u32 {
    router.tell(i, dead_letters.clone());
  }
  system.run_until_idle();

  let counts = counts.lock().unwrap();
  assert_eq!(counts.len(), 10, "all 10 routees must receive at least one message");
  let total: usize = counts.values().sum();
  assert_eq!(total, 1000, "all 1000 messages must be delivered");
  for (path, count) in counts.iter() {
    assert!(*count > 0, "routee {path} must receive at least one message");
  }
}

#[test]
fn random_pool_delivers_broadcast_to_all_six_routees_preserving_sender() {
  let mut system = new_system("RandomPoolBroadcast");
  let sender = system.actor_of(Props::new(|| IgnoringActor));
  let seen = Arc::new(Mutex::new(Vec::new()));
  let router = system.actor_of(
    Props::new({
      let seen = Arc::clone(&seen);
      move || RecordingRoutee { seen: Arc::clone(&seen) }
    })
    .with_router(RouterConfig { pool: PoolKind::Random, nr_of_instances: 6, router_dispatcher: None }),
  );

  router.tell(Broadcast::new(77_i32), sender.clone());
  system.run_until_idle();

  let records = seen.lock().unwrap();
  assert_eq!(records.len(), 6, "Broadcast must reach all 6 routees");
  let distinct: BTreeSet<String> = records.iter().map(|(r, _, _)| r.path().to_string()).collect();
  assert_eq!(distinct.len(), 6, "each of the 6 routees must receive the broadcast once");
  for (_, observed_sender, payload) in records.iter() {
    assert_eq!(observed_sender, &sender);
    assert_eq!(*payload, 77_i32);
  }
}

#[test]
fn empty_random_pool_routes_to_dead_letters() {
  let mut system = new_system("RandomPoolEmpty");
  let dead_letters = Arc::new(Mutex::new(Vec::new()));
  let collector = system.actor_of(Props::new({
    let dead_letters = Arc::clone(&dead_letters);
    move || DeadLetterCollector { payloads: Arc::clone(&dead_letters) }
  }));
  assert!(system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>()).unwrap());

  let router = system.actor_of(Props::new(|| IgnoringActor).with_router(RouterConfig {
    pool: PoolKind::Random,
    nr_of_instances: 0,
    router_dispatcher: None,
  }));

  router.tell("lost-random", system.dead_letters());
  system.run_until_idle();

  assert_eq!(*dead_letters.lock().unwrap(), vec!["lost-random".to_owned()]);
}
