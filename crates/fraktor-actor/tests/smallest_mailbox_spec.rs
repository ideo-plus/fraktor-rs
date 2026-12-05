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

//! Integration tests for `SmallestMailboxRoutingLogic` and `PoolKind::SmallestMailbox`.
//!
//! Mirrors `org.apache.pekko.routing.SmallestMailboxSpec` within the single-shard
//! `ManualExecutor` runtime (the multi-threaded `TestLatch` blocking variant is
//! tracked separately under issue #256).

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, DeadLetter, PoolKind, Props, RouterConfig};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::{Routee, RoutingLogic, SmallestMailboxRoutingLogic};

fn new_system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

struct IgnoringActor;

impl Actor for IgnoringActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

struct ForwardWhileProcessingRoutee {
  router: Arc<Mutex<Option<ActorRef>>>,
  forward_targets: Arc<Mutex<Vec<(ActorRef, ActorRef)>>>,
}

impl Actor for ForwardWhileProcessingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<&'static str>() == Some(&"trigger-idle") {
      let router = self.router.lock().unwrap().clone().expect("router must be stored");
      let self_ref = context.self_ref();
      // While this routee is actively processing (score 1) and the other two
      // routees are idle (score 0), both follow-up messages must go to the two
      // idle routees.
      for _ in 0..2 {
        router.tell(self_ref.clone(), self_ref.clone());
      }
      return;
    }
    if message.downcast_ref::<&'static str>() == Some(&"trigger-busy") {
      let router = self.router.lock().unwrap().clone().expect("router must be stored");
      let self_ref = context.self_ref();
      // Processing (1) + 1 queued self-message (1) = score 2, so 4 follow-up
      // messages must all land on the other two routees (scores 0, 0, 1, 1).
      self_ref.tell("busy-backlog", self_ref.clone());
      for _ in 0..4 {
        router.tell(self_ref.clone(), self_ref.clone());
      }
      return;
    }
    if let Some(origin) = message.downcast_ref::<ActorRef>() {
      self.forward_targets.lock().unwrap().push((origin.clone(), context.self_ref()));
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
fn smallest_mailbox_routing_logic_returns_no_routee_for_empty_slice() {
  let logic = SmallestMailboxRoutingLogic::new();
  let message = Message::new(1_u32);
  assert_eq!(logic.select(&message, &[]), Routee::NoRoutee);
}

#[test]
fn smallest_mailbox_pool_avoids_currently_processing_routee() {
  let mut system = new_system("SmallestMailboxProcessing");
  let router_slot = Arc::new(Mutex::new(None));
  let forward_targets = Arc::new(Mutex::new(Vec::new()));

  let router = system.actor_of(
    Props::new({
      let router_slot = Arc::clone(&router_slot);
      let forward_targets = Arc::clone(&forward_targets);
      move || ForwardWhileProcessingRoutee {
        router: Arc::clone(&router_slot),
        forward_targets: Arc::clone(&forward_targets),
      }
    })
    .with_router(RouterConfig { pool: PoolKind::SmallestMailbox, nr_of_instances: 3, router_dispatcher: None }),
  );
  *router_slot.lock().unwrap() = Some(router.clone());

  router.tell("trigger-idle", system.dead_letters());
  system.run_until_idle();

  {
    let records = forward_targets.lock().unwrap();
    assert_eq!(records.len(), 2, "both follow-up messages must be delivered");
    let mut recipients = BTreeSet::new();
    for (origin, recipient) in records.iter() {
      assert_ne!(origin, recipient, "currently processing routee must not be chosen while idle routees are available");
      recipients.insert(recipient.path().to_string());
    }
    assert_eq!(recipients.len(), 2, "both idle routees must each receive one message");
  }

  forward_targets.lock().unwrap().clear();
  router.tell("trigger-busy", system.dead_letters());
  system.run_until_idle();

  let records = forward_targets.lock().unwrap();
  assert_eq!(records.len(), 4, "all 4 follow-up messages must be delivered");
  for (origin, recipient) in records.iter() {
    assert_ne!(origin, recipient, "busy processing routee with backlog must not be chosen over lighter routees");
  }
}

#[test]
fn smallest_mailbox_logic_selects_routee_with_fewest_queued_messages_in_second_pass() {
  let mut system = new_system("SmallestMailboxQueueDepth");
  let a = system.actor_of(Props::new(|| IgnoringActor));
  let b = system.actor_of(Props::new(|| IgnoringActor));
  let c = system.actor_of(Props::new(|| IgnoringActor));
  system.run_until_idle();

  let dead_letters = system.dead_letters();
  for _ in 0..5 {
    a.tell(1_u32, dead_letters.clone());
  }
  b.tell(1_u32, dead_letters.clone());
  for _ in 0..3 {
    c.tell(1_u32, dead_letters.clone());
  }

  let routees = [Routee::ActorRef(a.clone()), Routee::ActorRef(b.clone()), Routee::ActorRef(c.clone())];
  let logic = SmallestMailboxRoutingLogic::new();
  let probe = Message::new(99_u32);

  assert_eq!(
    logic.select(&probe, &routees),
    Routee::ActorRef(b.clone()),
    "second pass must select the routee with the smallest queue depth (1 < 3 < 5)"
  );

  for _ in 0..10 {
    b.tell(2_u32, dead_letters.clone());
  }
  assert_eq!(
    logic.select(&probe, &routees),
    Routee::ActorRef(c.clone()),
    "after b accumulates more messages, c (3 < 5 < 11) must be selected"
  );

  system.run_until_idle();
}

#[test]
fn smallest_mailbox_logic_prefers_live_routee_over_terminated_and_falls_back_randomly_when_all_terminated() {
  let mut system = new_system("SmallestMailboxTerminated");
  let a = system.actor_of(Props::new(|| IgnoringActor));
  let b = system.actor_of(Props::new(|| IgnoringActor));
  let c = system.actor_of(Props::new(|| IgnoringActor));
  system.run_until_idle();

  // Stop `a` so its mailbox is closed, while `b` has queued messages.
  system.stop(&a);
  system.run_until_idle();

  let dead_letters = system.dead_letters();
  for _ in 0..4 {
    b.tell(1_u32, dead_letters.clone());
  }
  for _ in 0..6 {
    c.tell(1_u32, dead_letters.clone());
  }

  let routees = [Routee::ActorRef(a.clone()), Routee::ActorRef(b.clone()), Routee::ActorRef(c.clone())];
  let logic = SmallestMailboxRoutingLogic::new();
  let probe = Message::new(7_u32);

  assert_eq!(
    logic.select(&probe, &routees),
    Routee::ActorRef(b.clone()),
    "terminated routee must not win over a live routee with queued messages"
  );

  // Now terminate all remaining routees.
  system.stop(&b);
  system.stop(&c);
  system.run_until_idle();

  let mut distinct = BTreeSet::new();
  for _ in 0..64 {
    let picked = logic.select(&probe, &routees);
    assert!(routees.contains(&picked), "all-terminated fallback must return a routee from the slice");
    if let Routee::ActorRef(r) = picked {
      distinct.insert(r.path().to_string());
    }
  }
  assert!(distinct.len() > 1, "all-terminated fallback must distribute randomly across routees, saw only {distinct:?}");
}

#[test]
fn empty_smallest_mailbox_pool_routes_to_dead_letters() {
  let mut system = new_system("SmallestMailboxEmpty");
  let dead_letters = Arc::new(Mutex::new(Vec::new()));
  let collector = system.actor_of(Props::new({
    let dead_letters = Arc::clone(&dead_letters);
    move || DeadLetterCollector { payloads: Arc::clone(&dead_letters) }
  }));
  assert!(system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>()).unwrap());

  let router = system.actor_of(Props::new(|| IgnoringActor).with_router(RouterConfig {
    pool: PoolKind::SmallestMailbox,
    nr_of_instances: 0,
    router_dispatcher: None,
  }));

  router.tell("lost-smallest", system.dead_letters());
  system.run_until_idle();

  assert_eq!(*dead_letters.lock().unwrap(), vec!["lost-smallest".to_owned()]);
}
