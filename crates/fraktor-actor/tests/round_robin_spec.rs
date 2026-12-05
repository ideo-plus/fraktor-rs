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

//! Regression tests for `RoundRobinPool` / `RoundRobinGroup` and router
//! management messages (`RoundRobinSpec.scala` port, refs #269).

use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::deploy::GroupKind;
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, GroupRouterConfig, PoisonPill, PoolKind, Props, RouterConfig, Terminated,
};
use fraktor_actor_kernel::kernel::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::{
  AddRoutee, AdjustPoolSize, Broadcast, GetRoutees, RemoveRoutee, RoundRobinRoutingLogic, Routee, Routees, Router,
};

fn new_system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

struct CountingRoutee {
  counts: Arc<Mutex<BTreeMap<String, usize>>>,
  stopped: Arc<Mutex<Vec<String>>>,
}

impl Actor for CountingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.is::<i32>() || message.is::<&'static str>() {
      let path = context.self_ref().path().to_string();
      *self.counts.lock().unwrap().entry(path).or_insert(0) += 1;
    }
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) {
    self.stopped.lock().unwrap().push(context.self_ref().path().to_string());
  }
}

struct WatchTerminatedActor {
  target: ActorRef,
  terminated: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for WatchTerminatedActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    context.watch(&self.target);
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if let Some(t) = message.downcast_ref::<Terminated>() {
      self.terminated.lock().unwrap().push(t.target().clone());
    }
  }
}

struct DirectRouterActor {
  router: Option<Router>,
  counts: Arc<Mutex<BTreeMap<String, usize>>>,
  stopped_children: Arc<Mutex<Vec<String>>>,
}

impl Actor for DirectRouterActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    let mut routees = Vec::new();
    for _ in 0..3 {
      let counts = Arc::clone(&self.counts);
      let stopped = Arc::clone(&self.stopped_children);
      let child = context.actor_of_with_strategy(
        Props::new(move || CountingRoutee { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }),
        fraktor_actor_kernel::kernel::supervision::SupervisorStrategy::default_strategy(),
      );
      context.watch(&child);
      routees.push(Routee::ActorRef(child));
    }
    self.router = Some(Router::new(Arc::new(RoundRobinRoutingLogic::new()), routees));
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(t) = message.downcast_ref::<Terminated>() {
      if let Some(router) = self.router.take() {
        let updated = router.remove_routee(&Routee::ActorRef(t.target().clone()));
        let empty = updated.routees().is_empty();
        self.router = Some(updated);
        if empty {
          let self_ref = context.self_ref();
          context.stop(&self_ref);
        }
      }
      return;
    }
    if let Some(router) = &self.router {
      let dead_letters = context.dead_letters();
      router.route(message, context.sender(), &dead_letters);
    }
  }
}

#[test]
fn round_robin_pool_shuts_down_all_routees_when_router_stops() {
  let mut system = new_system("RoundRobinPoolShutdown");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  let router = system.actor_of(
    Props::new({
      let counts = Arc::clone(&counts);
      let stopped = Arc::clone(&stopped);
      move || CountingRoutee { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
    })
    .with_router(RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 3, router_dispatcher: None }),
  );
  system.run_until_idle();

  router.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();

  assert_eq!(stopped.lock().unwrap().len(), 3);
}

#[test]
fn round_robin_pool_delivers_messages_in_round_robin_fashion() {
  let mut system = new_system("RoundRobinPoolDelivery");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  let router = system.actor_of(
    Props::new({
      let counts = Arc::clone(&counts);
      let stopped = Arc::clone(&stopped);
      move || CountingRoutee { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
    })
    .with_router(RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 3, router_dispatcher: None }),
  );

  let dead_letters = system.dead_letters();
  for i in 0..9 {
    router.tell(i, dead_letters.clone());
  }
  system.run_until_idle();

  let counts = counts.lock().unwrap();
  assert_eq!(counts.len(), 3);
  assert!(counts.values().all(|&c| c == 3), "expected 3 each, got {counts:?}");
}

#[test]
fn round_robin_pool_delivers_broadcast_to_all_routees() {
  let mut system = new_system("RoundRobinPoolBroadcast");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  let router = system.actor_of(
    Props::new({
      let counts = Arc::clone(&counts);
      let stopped = Arc::clone(&stopped);
      move || CountingRoutee { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
    })
    .with_router(RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 4, router_dispatcher: None }),
  );

  router.tell(Broadcast::new("all"), system.dead_letters());
  system.run_until_idle();

  let counts = counts.lock().unwrap();
  assert_eq!(counts.len(), 4);
  assert!(counts.values().all(|&c| c == 1), "expected 1 each, got {counts:?}");
}

#[test]
fn round_robin_pool_controlled_with_management_messages() {
  let mut system = new_system("RoundRobinPoolManagement");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  let router = system.actor_of(
    Props::new({
      let counts = Arc::clone(&counts);
      let stopped = Arc::clone(&stopped);
      move || CountingRoutee { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
    })
    .with_router(RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 3, router_dispatcher: None }),
  );

  let ask1 = router.ask(GetRoutees);
  system.run_until_idle();
  let r1 = ask1.try_await_result(Duration::from_secs(1)).unwrap();
  assert_eq!(r1.downcast_ref::<Routees>().unwrap().routees().len(), 3);

  let dead_letters = system.dead_letters();
  router.tell(AdjustPoolSize::new(4), dead_letters.clone());
  let ask2 = router.ask(GetRoutees);
  system.run_until_idle();
  let r2 = ask2.try_await_result(Duration::from_secs(1)).unwrap();
  assert_eq!(r2.downcast_ref::<Routees>().unwrap().routees().len(), 7);

  router.tell(AdjustPoolSize::new(-2), dead_letters.clone());
  let ask3 = router.ask(GetRoutees);
  system.run_until_idle();
  let r3 = ask3.try_await_result(Duration::from_secs(1)).unwrap();
  assert_eq!(r3.downcast_ref::<Routees>().unwrap().routees().len(), 5);

  let extra = system
    .actor_of_named(
      Props::new({
        let counts = Arc::clone(&counts);
        let stopped = Arc::clone(&stopped);
        move || CountingRoutee { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
      }),
      "extra-worker",
    )
    .expect("extra spawns");
  let selection = system.actor_selection(&ActorPath::from_string(&extra.path().to_string()).unwrap());
  let sel_routee = Routee::ActorSelection(selection);

  router.tell(AddRoutee::new(sel_routee.clone()), dead_letters.clone());
  let ask4 = router.ask(GetRoutees);
  system.run_until_idle();
  let r4 = ask4.try_await_result(Duration::from_secs(1)).unwrap();
  assert_eq!(r4.downcast_ref::<Routees>().unwrap().routees().len(), 6);

  router.tell(RemoveRoutee::new(sel_routee), dead_letters);
  let ask5 = router.ask(GetRoutees);
  system.run_until_idle();
  let r5 = ask5.try_await_result(Duration::from_secs(1)).unwrap();
  assert_eq!(r5.downcast_ref::<Routees>().unwrap().routees().len(), 5);
}

#[test]
fn round_robin_pool_adjust_pool_size_does_not_shrink_below_one() {
  let mut system = new_system("RoundRobinPoolMinOne");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  let router = system.actor_of(
    Props::new({
      let counts = Arc::clone(&counts);
      let stopped = Arc::clone(&stopped);
      move || CountingRoutee { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }
    })
    .with_router(RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 3, router_dispatcher: None }),
  );

  router.tell(AdjustPoolSize::new(-10), system.dead_letters());
  let ask = router.ask(GetRoutees);
  system.run_until_idle();

  let reply = ask.try_await_result(Duration::from_secs(1)).unwrap();
  assert_eq!(reply.downcast_ref::<Routees>().unwrap().routees().len(), 1);
  assert_eq!(stopped.lock().unwrap().len(), 2);
}

#[test]
fn round_robin_group_delivers_messages_in_round_robin_fashion() {
  let mut system = new_system("RoundRobinGroupDelivery");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped = Arc::new(Mutex::new(Vec::new()));

  for name in ["g1", "g2", "g3"] {
    let counts = Arc::clone(&counts);
    let stopped = Arc::clone(&stopped);
    system
      .actor_of_named(
        Props::new(move || CountingRoutee { counts: Arc::clone(&counts), stopped: Arc::clone(&stopped) }),
        name,
      )
      .expect("group worker spawns");
  }

  let router = system.actor_of(Props::empty().with_group_router(GroupRouterConfig {
    kind: GroupKind::RoundRobin,
    paths: vec!["/user/g1".into(), "/user/g2".into(), "/user/g3".into()],
    router_dispatcher: None,
  }));

  let dead_letters = system.dead_letters();
  for i in 0..9 {
    router.tell(i, dead_letters.clone());
  }
  system.run_until_idle();

  let counts = counts.lock().unwrap();
  assert_eq!(counts.len(), 3);
  assert!(counts.values().all(|&c| c == 3), "expected 3 each, got {counts:?}");
}

#[test]
fn direct_router_in_actor_stops_when_all_routees_terminate() {
  let mut system = new_system("DirectRouterInActor");
  let counts = Arc::new(Mutex::new(BTreeMap::new()));
  let stopped_children = Arc::new(Mutex::new(Vec::new()));
  let terminated = Arc::new(Mutex::new(Vec::new()));

  let parent = system.actor_of(Props::new({
    let counts = Arc::clone(&counts);
    let stopped_children = Arc::clone(&stopped_children);
    move || DirectRouterActor {
      router: None,
      counts: Arc::clone(&counts),
      stopped_children: Arc::clone(&stopped_children),
    }
  }));
  let _watcher = system.actor_of(Props::new({
    let parent = parent.clone();
    let terminated = Arc::clone(&terminated);
    move || WatchTerminatedActor { target: parent.clone(), terminated: Arc::clone(&terminated) }
  }));
  system.run_until_idle();

  let dead_letters = system.dead_letters();
  for i in 0..6 {
    parent.tell(i, dead_letters.clone());
  }
  system.run_until_idle();
  assert!(counts.lock().unwrap().values().all(|&c| c == 2));

  parent.tell(Broadcast::new(PoisonPill), dead_letters);
  system.run_until_idle();

  assert_eq!(stopped_children.lock().unwrap().len(), 3);
  assert_eq!(terminated.lock().unwrap().as_slice(), &[parent]);
}
