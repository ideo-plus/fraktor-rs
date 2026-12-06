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

//! Ports of Pekko v2.0.0 `ConfiguredLocalRoutingSpec`: the router of a
//! creation is taken from the `Props` or from the deployment section of
//! its path. The original reads the router configuration of the routed
//! cell; the port observes the routees `GetRoutees` reports instead.

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    deploy::{
      CustomRouterRegistry, DefaultResizer, DeployError, Deployer, DeploymentSection, NumberOfInstances,
      RouterSelection,
    },
    Actor, ActorContext, ActorCreationError, CustomRouterConfig, FromConfig, PoolKind, Props, RouterConfig,
  },
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  message::Message,
  routing::{CustomRoutee, GetRoutees, Routee, Routees, Router, RoutingLogic},
  setup::ActorSystemSetup,
  supervision::{Directive, SupervisorStrategy},
};

type Deliveries = Arc<Mutex<BTreeMap<String, usize>>>;

const MY_ROUTER: &str = "org.apache.pekko.routing.ConfiguredLocalRoutingSpec$MyRouter";

struct CountingRoutee(Deliveries);

impl Actor for CountingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) {
    *self.0.lock().unwrap().entry(context.self_ref().path().to_string()).or_insert(0) += 1;
  }
}

struct MyRouter(BTreeMap<String, String>);

impl CustomRouterConfig for MyRouter {
  fn create_router(&self) -> Router {
    Router::new(Arc::new(MyRoutingLogic(self.0.clone())), Vec::new())
  }
}

struct MyRoutingLogic(BTreeMap<String, String>);

impl RoutingLogic for MyRoutingLogic {
  fn select(&self, message: &Message, _routees: &[Routee]) -> Routee {
    let key = message.downcast_ref::<&'static str>().expect("the case sends a key");
    Routee::Custom(Arc::new(MyRoutee(self.0[*key].clone())))
  }
}

struct MyRoutee(String);

impl CustomRoutee for MyRoutee {
  fn send(&self, _message: Message, sender: ActorRef) {
    sender.tell(self.0.clone(), sender.clone());
  }
}

fn routers() -> CustomRouterRegistry {
  CustomRouterRegistry::new()
    .with_router(MY_ROUTER, |section| Arc::new(MyRouter(section.settings.clone())) as Arc<dyn CustomRouterConfig>)
}

fn pool(kind: RouterSelection, nr_of_instances: i32) -> DeploymentSection {
  DeploymentSection {
    router: kind,
    nr_of_instances: NumberOfInstances::Value(nr_of_instances),
    ..DeploymentSection::default()
  }
}

fn system() -> ActorSystem {
  let mut config_section = pool(RouterSelection::RandomPool, 4);
  config_section.pool_dispatcher_given = true;
  let my_router = DeploymentSection {
    router: RouterSelection::from_setting(MY_ROUTER),
    settings: BTreeMap::from([("foo".to_string(), "bar".to_string())]),
    ..DeploymentSection::default()
  };
  let paths = DeploymentSection {
    router: RouterSelection::RandomGroup,
    routees_paths: vec!["/user/service1".to_string(), "/user/service2".to_string()],
    ..DeploymentSection::default()
  };
  let sections = [
    ("/config", config_section),
    ("/paths", paths),
    ("/weird", pool(RouterSelection::RoundRobinPool, 3)),
    ("/weird/*", pool(RouterSelection::RoundRobinPool, 2)),
    ("/myrouter", my_router),
    ("/sys-parent/round", pool(RouterSelection::RoundRobinPool, 6)),
  ];
  let deployer = Deployer::from_sections_with_routers(
    sections.into_iter().map(|(path, section)| (path.to_string(), section)),
    &routers(),
  )
  .expect("the deployments are valid");
  let setup = ActorSystemSetup::empty().with_setup(deployer);
  ActorSystem::with_setup("ConfiguredLocalRoutingSpec", Arc::new(ChannelBoundary::new()), setup)
}

fn routees_of(system: &mut ActorSystem, router: &ActorRef) -> Vec<Routee> {
  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  let reply = ask.try_await_result(Duration::from_secs(1)).expect("the router answers");
  reply.downcast_ref::<Routees>().expect("the reply is Routees").routees().to_vec()
}

#[test]
fn be_picked_up_from_props() {
  let mut system = system();
  let deliveries = Deliveries::default();
  let routee = Props::new({
    let deliveries = Arc::clone(&deliveries);
    move || CountingRoutee(Arc::clone(&deliveries))
  });
  let router = RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 12, router_dispatcher: None };
  let actor = system.actor_of_named(routee.with_router(router), "someOther").unwrap();
  system.run_until_idle();

  let routees = routees_of(&mut system, &actor);
  assert_eq!(routees.len(), 12);
  assert!(routees.iter().all(|routee| matches!(routee, Routee::ActorRef(_))));
  for n in 0..12_u32 {
    actor.tell(n, system.dead_letters());
  }
  system.run_until_idle();
  let deliveries = deliveries.lock().unwrap();
  assert_eq!(deliveries.len(), 12, "each of the 12 routees takes a turn");
  assert!(deliveries.values().all(|&count| count == 1));
}

#[test]
fn use_routees_paths_from_config() {
  let mut system = system();
  let router = RouterConfig { pool: PoolKind::Random, nr_of_instances: 12, router_dispatcher: None };
  let actor = system.actor_of_named(Props::empty().with_router(router), "paths").unwrap();
  system.run_until_idle();

  let paths: Vec<Vec<String>> = routees_of(&mut system, &actor)
    .into_iter()
    .map(|routee| match routee {
      | Routee::ActorSelection(selection) => selection.path().elements(),
      | other => panic!("a group routes to selections, not {other:?}"),
    })
    .collect();
  assert_eq!(paths, [["user", "service1"], ["user", "service2"]]);
}

#[test]
fn fail_with_an_exception_if_not_correct() {
  let mut system = system();
  let result = system.try_actor_of(Props::empty().with_from_config(FromConfig::default()), None);
  assert!(matches!(result, Err(ActorCreationError::Configuration(_))), "{result:?}");
}

// Original: `class SendRefAtStartup`, which sends its own handle to the test
// actor when it starts.
struct SendRefAtStartup(Arc<Mutex<Vec<ActorRef>>>);

impl Actor for SendRefAtStartup {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    self.0.lock().unwrap().push(context.self_ref());
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

// The original's `expectNoMessage` after the three startups: the routees
// match `/weird/*`, yet do not become routers of their own.
#[test]
fn not_get_confused_when_trying_to_wildcard_configure_children() {
  let mut system = system();
  let started = Arc::new(Mutex::new(Vec::new()));
  let routee = Props::new({
    let started = Arc::clone(&started);
    move || SendRefAtStartup(Arc::clone(&started))
  });
  system.actor_of_named(routee.with_from_config(FromConfig::default()), "weird").unwrap();
  system.run_until_idle();

  let started = started.lock().unwrap();
  let received: BTreeSet<String> =
    started.iter().map(|routee| format!("/{}", routee.path().elements().join("/"))).collect();
  let expected: BTreeSet<String> = ['a', 'b', 'c'].iter().map(|i| format!("/user/weird/${i}")).collect();
  assert_eq!(received, expected);
  assert_eq!(started.len(), 3, "{started:?}");
}

#[test]
fn support_custom_router() {
  let mut system = system();
  let myrouter = system.actor_of_named(Props::empty().with_from_config(FromConfig::default()), "myrouter").unwrap();
  system.run_until_idle();

  let reply = myrouter.ask("foo");
  system.run_until_idle();
  let reply = reply.try_await_result(Duration::from_secs(1)).expect("the router's routee answers");
  assert_eq!(reply.downcast_ref::<String>().map(String::as_str), Some("bar"));
}

#[test]
fn a_router_name_nothing_is_registered_under_is_refused() {
  let section = DeploymentSection { router: RouterSelection::from_setting(MY_ROUTER), ..DeploymentSection::default() };
  let error = Deployer::from_sections([("/myrouter".to_string(), section)]).expect_err("nothing is registered");
  assert!(matches!(&error, DeployError::UnsupportedRouter { selection, .. } if selection == MY_ROUTER), "{error:?}");
}

// Original: `class Parent`, which answers `(props, name)` with a child.
struct Parent;

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    let Some((props, name)) = message.downcast_ref::<(Props, &'static str)>() else {
      return;
    };
    let child = context.actor_of(props.clone(), name).expect("the parent starts the router");
    let sender = context.sender();
    context.tell(&sender, child);
  }
}

// Original: `TestActors.echoActorProps`.
struct Echo;

impl Actor for Echo {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      let sender = context.sender();
      context.tell(&sender, text);
    }
  }
}

struct Replies(Arc<Mutex<Vec<(&'static str, ActorRef)>>>);

impl Actor for Replies {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      self.0.lock().unwrap().push((text, context.sender()));
    }
  }
}

// The original's `collectRouteePaths` sends "1" to "10" from the probe and
// takes `lastSender` of each echo; the port keeps the sender of each reply.
#[test]
fn load_settings_from_config_for_local_child_router_of_system_actor() {
  let mut system = system();
  let parent = system.system_actor_of(Props::new(|| Parent), "sys-parent").unwrap();
  let ask = parent.ask((Props::new(|| Echo).with_from_config(FromConfig::default()), "round"));
  system.run_until_idle();
  let reply = ask.try_await_result(Duration::from_secs(1)).expect("the parent answers");
  let router = reply.downcast_ref::<ActorRef>().expect("the reply is the router").clone();

  let replies = Arc::new(Mutex::new(Vec::new()));
  let probe = system.actor_of(Props::new({
    let replies = Arc::clone(&replies);
    move || Replies(Arc::clone(&replies))
  }));
  const MESSAGES: [&str; 10] = ["1", "2", "3", "4", "5", "6", "7", "8", "9", "10"];
  for message in MESSAGES {
    router.tell(message, probe.clone());
    system.run_until_idle();
  }
  let replies = replies.lock().unwrap();
  assert_eq!(replies.iter().map(|(text, _)| *text).collect::<Vec<_>>(), MESSAGES);
  let children: BTreeSet<String> = replies.iter().map(|(_, sender)| sender.path().to_string()).collect();
  assert_eq!(children.len(), 6, "{children:?}");
  system.stop(&router);
}

// RED test for #1217 (docs/pekko-differences.md row 177):
// Pekko v2.0.0 `RouterConfig.scala:116-133` (`PoolOverrideUnsetConfig.overrideUnsetConfig`),
// `RouterConfig.scala:305-345` (`FromConfig.withResizer` / `withSupervisorStrategy`), and
// `ConfiguredLocalRoutingSpec.scala:147-151` ("be overridable in config", expecting
// `RandomPool(nrOfInstances = 4, usePoolDispatcher = true)`).
#[test]
fn router_config_must_preserve_pool_dispatcher_resizer_and_supervisor_strategy_from_config() {
  let resizer = DefaultResizer::defaults();
  let strategy = SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Stop);

  // 1. `FromConfig` carries `resizer` and `supervisor_strategy` (`RouterConfig.scala:328-336`).
  let from_config = FromConfig::default().with_resizer(resizer.clone()).with_supervisor_strategy(strategy.clone());
  assert_eq!(from_config.resizer(), Some(&resizer));
  assert!(from_config.supervisor_strategy().is_some());

  // 2. Pool `RouterConfig` carries `resizer`, `supervisor_strategy`, and `use_pool_dispatcher`
  // (`RouterConfig.scala:116-133`, `ConfiguredLocalRoutingSpec.scala:147-151`).
  let props_pool = RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 12, router_dispatcher: None }
    .with_resizer(resizer.clone())
    .with_supervisor_strategy(strategy);
  let config_pool =
    RouterConfig { pool: PoolKind::Random, nr_of_instances: 4, router_dispatcher: None }.with_pool_dispatcher(true);
  let resolved = config_pool.override_unset_config(&props_pool);

  assert_eq!(resolved.pool, PoolKind::Random);
  assert_eq!(resolved.nr_of_instances, 4);
  assert!(resolved.use_pool_dispatcher(), "pool-dispatcher from config section must be preserved");
  assert_eq!(resolved.resizer(), Some(&resizer), "unset resizer in config falls back to Props pool");
  assert!(
    resolved.supervisor_strategy().is_some(),
    "unset supervisorStrategy in config falls back to Props pool",
  );

  // 3. Deployment `/config` overrides `RoundRobinPool(12)` with `RandomPool(4, usePoolDispatcher = true)`
  // (`ConfiguredLocalRoutingSpec.scala:147-151`).
  let mut system = system();
  let actor = system.actor_of_named(Props::new(|| Echo).with_router(props_pool), "config").unwrap();
  system.run_until_idle();
  assert_eq!(routees_of(&mut system, &actor).len(), 4);
  system.stop(&actor);
}
