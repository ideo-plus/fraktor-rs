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

//! Ports of the Pekko v2.0.0 `RoutingSpec` cases that take a router from
//! the deployment section of its path.

use core::error::Error;
use core::time::Duration;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    deploy::{Deployer, DeploymentSection, NumberOfInstances, RouterSelection},
    Actor, ActorContext, ActorCreationError, FromConfig, PoolKind, Props, RouterConfig, Terminated,
  },
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  message::Message,
  routing::{GetRoutees, Routees},
  setup::ActorSystemSetup,
};

struct TestActor;

impl Actor for TestActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

struct Watcher {
  target: ActorRef,
  terminated: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    context.watch(&self.target);
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.terminated.lock().unwrap().push(terminated.target().clone());
    }
  }
}

fn round_robin_pool(nr_of_instances: i32) -> DeploymentSection {
  DeploymentSection {
    router: RouterSelection::RoundRobinPool,
    nr_of_instances: NumberOfInstances::Value(nr_of_instances),
    ..DeploymentSection::default()
  }
}

fn system_with(name: &str, sections: Vec<(&str, DeploymentSection)>) -> ActorSystem {
  let deployer = Deployer::from_sections(sections.into_iter().map(|(path, section)| (path.to_string(), section)))
    .expect("the deployments are valid");
  let setup = ActorSystemSetup::empty().with_setup(deployer);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn system() -> ActorSystem {
  system_with(
    "RoutingSpec",
    vec![("/router1", round_robin_pool(3)), ("/router2", round_robin_pool(3)), ("/router3", round_robin_pool(0))],
  )
}

fn test_actor() -> Props {
  Props::new(|| TestActor)
}

fn routee_count(system: &mut ActorSystem, router: &ActorRef) -> usize {
  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  let reply = ask.try_await_result(Duration::from_secs(1)).expect("the router answers");
  reply.downcast_ref::<Routees>().expect("the reply is Routees").routees().len()
}

#[test]
fn use_configured_nr_of_instances_when_from_config() {
  let mut system = system();
  let router = system.actor_of_named(test_actor().with_from_config(FromConfig::default()), "router1").unwrap();
  system.run_until_idle();
  assert_eq!(routee_count(&mut system, &router), 3);

  let terminated = Arc::new(Mutex::new(Vec::new()));
  let _watcher = system.actor_of(Props::new({
    let target = router.clone();
    let terminated = Arc::clone(&terminated);
    move || Watcher { target: target.clone(), terminated: Arc::clone(&terminated) }
  }));
  system.run_until_idle();
  system.stop(&router);
  system.run_until_idle();
  assert_eq!(terminated.lock().unwrap().as_slice(), &[router]);
}

#[test]
fn use_configured_nr_of_instances_when_router_is_specified() {
  let mut system = system();
  let pool = RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 2, router_dispatcher: None };
  let router = system.actor_of_named(test_actor().with_router(pool), "router2").unwrap();
  system.run_until_idle();
  assert_eq!(routee_count(&mut system, &router), 3);
}

#[test]
fn throw_suitable_exception_when_not_configured() {
  let mut system = system();
  let result = system.actor_of_named(test_actor().with_from_config(FromConfig::default()), "routerNotDefined");
  let Err(ActorCreationError::Configuration(error)) = result else {
    panic!("a router missing from the deployment is a configuration error: {result:?}");
  };
  assert!(error.to_string().contains("routerNotDefined"), "{error}");
  let cause = error.source().expect("the missing router is the cause").to_string();
  assert!(cause.contains("Configuration missing for router"), "{cause}");
}

#[test]
fn allow_external_configuration() {
  let mut system = system_with(
    "FromConfig",
    vec![("/routed", DeploymentSection { router: RouterSelection::RoundRobinPool, ..DeploymentSection::default() })],
  );
  assert!(system.actor_of_named(test_actor().with_from_config(FromConfig::default()), "routed").is_ok());
}
