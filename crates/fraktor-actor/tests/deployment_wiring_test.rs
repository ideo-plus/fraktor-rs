// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The dispatcher and mailbox of a deployment override the `Props` of an
//! actor created at its path, as `LocalActorRefProvider.actorOf` does
//! (Pekko v2.0.0 `ActorRefProvider.scala:691-708`).

use core::time::Duration;
use std::sync::{mpsc, Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    deploy::{Deployer, DeploymentSection},
    dispatch_settings::{DispatchSettings, MailboxDefinition, MailboxKind},
    Actor, ActorContext, ActorCreationError, PoolKind, Props, RouterConfig,
  },
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  message::Message,
  routing::{AdjustPoolSize, GetRoutees, Routees},
  setup::ActorSystemSetup,
  supervision::SupervisorStrategy,
};

const BOUNDED: &str = "pekko.actor.mailbox.bounded-queue-based";
const UNBOUNDED_DEQUE: &str = "pekko.actor.mailbox.unbounded-deque-based";
const BURST: [&str; 3] = ["first", "second", "third"];

type Received = Arc<Mutex<Vec<&'static str>>>;

struct Recorder(Received);

impl Actor for Recorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      self.0.lock().unwrap().push(text);
    }
  }
}

fn recorder() -> (Props, Received) {
  let received = Received::default();
  let sink = Arc::clone(&received);
  (Props::new(move || Recorder(Arc::clone(&sink))), received)
}

fn section(dispatcher: &str, mailbox: &str) -> DeploymentSection {
  DeploymentSection { dispatcher: dispatcher.to_string(), mailbox: mailbox.to_string(), ..DeploymentSection::default() }
}

fn system(deployments: &[(&str, DeploymentSection)]) -> ActorSystem {
  let mut settings = DispatchSettings::new();
  settings
    .define_mailbox(BOUNDED, MailboxDefinition::bounded(2, 0))
    .define_dispatcher("bounded-dispatcher", MailboxDefinition::bounded(2, 0))
    .set_dispatcher_mailbox_kind("bounded-dispatcher", MailboxKind::Bounded);
  let deployer = Deployer::from_sections(deployments.iter().map(|(path, section)| (path.to_string(), section.clone())))
    .expect("the deployments are valid");
  let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(deployer);
  ActorSystem::with_setup("DeploymentWiring", Arc::new(ChannelBoundary::new()), setup)
}

fn burst(system: &mut ActorSystem, actor: &ActorRef, received: &Received) -> Vec<&'static str> {
  for text in BURST {
    actor.tell(text, actor.clone());
  }
  system.run_until_idle();
  std::mem::take(&mut *received.lock().unwrap())
}

fn is_configuration_error(result: Result<ActorRef, ActorCreationError>) -> bool {
  matches!(result, Err(ActorCreationError::Configuration(_)))
}

#[test]
fn a_deployed_mailbox_bounds_the_actor_at_its_path_only() {
  let mut system = system(&[("/bounded", section("", BOUNDED))]);
  let (props, received) = recorder();
  let deployed = system.actor_of_named(props.clone(), "bounded").unwrap();
  assert_eq!(burst(&mut system, &deployed, &received), ["first", "second"]);
  let undeployed = system.actor_of_named(props, "free").unwrap();
  assert_eq!(burst(&mut system, &undeployed, &received), BURST);
}

#[test]
fn a_deployed_mailbox_overrides_the_mailbox_of_the_props() {
  let mut system = system(&[("/bounded", section("", BOUNDED))]);
  let (props, received) = recorder();
  let actor = system.actor_of_named(props.with_mailbox(UNBOUNDED_DEQUE), "bounded").unwrap();
  assert_eq!(burst(&mut system, &actor, &received), ["first", "second"]);
}

#[test]
fn a_deployed_dispatcher_overrides_the_dispatcher_of_the_props() {
  let mut system =
    system(&[("/via-dispatcher", section("bounded-dispatcher", "")), ("/absent", section("absent", ""))]);
  let (props, received) = recorder();
  let actor = system.actor_of_named(props.clone().with_dispatcher("absent"), "via-dispatcher").unwrap();
  assert_eq!(burst(&mut system, &actor, &received), ["first", "second"]);
  assert!(is_configuration_error(system.actor_of_named(props.clone().with_dispatcher("bounded-dispatcher"), "absent")));
  assert!(system.actor_of_named(props, "elsewhere").is_ok());
}

#[test]
fn a_dispatcher_same_as_parent_is_refused_until_it_can_be_inherited() {
  let mut system = system(&[("/inherit", section("..", ""))]);
  assert!(is_configuration_error(system.actor_of_named(recorder().0, "inherit")));
}

struct Parent {
  child: Props,
  named: bool,
  report: mpsc::Sender<ActorRef>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    let child = if self.named {
      context.actor_of(self.child.clone(), "child").unwrap()
    } else {
      context.actor_of_with_strategy(self.child.clone(), SupervisorStrategy::default_strategy())
    };
    self.report.send(child).unwrap();
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

fn child_of(system: &mut ActorSystem, child: Props, named: bool) -> ActorRef {
  let (report, children) = mpsc::channel();
  let parent = Props::new(move || Parent { child: child.clone(), named, report: report.clone() });
  system.actor_of_named(parent, "parent").unwrap();
  system.run_until_idle();
  children.try_recv().expect("the parent started its child")
}

#[test]
fn a_named_child_is_deployed_by_its_own_path() {
  let mut system = system(&[("/parent/child", section("", BOUNDED))]);
  let (props, received) = recorder();
  let child = child_of(&mut system, props, true);
  assert_eq!(burst(&mut system, &child, &received), ["first", "second"]);
}

#[test]
fn an_anonymous_child_is_deployed_by_its_generated_path() {
  let mut system = system(&[("/parent/*", section("", BOUNDED))]);
  let (props, received) = recorder();
  let child = child_of(&mut system, props, false);
  assert_eq!(burst(&mut system, &child, &received), ["first", "second"]);
}

#[test]
fn a_router_head_keeps_the_mailbox_of_its_props() {
  let mut system = system(&[("/pool", section("", BOUNDED))]);
  let (props, received) = recorder();
  let router = RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 1, router_dispatcher: None };
  let head = system.actor_of_named(props.with_router(router), "pool").unwrap();
  system.run_until_idle();
  assert_eq!(burst(&mut system, &head, &received), BURST);
}

#[test]
fn a_pool_routee_keeps_the_props_its_head_verified() {
  let mut system = system(&[("/pool/*", section("absent", ""))]);
  let (props, received) = recorder();
  let router = RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 1, router_dispatcher: None };
  let head = system.actor_of_named(props.with_router(router), "pool").unwrap();
  system.run_until_idle();
  assert_eq!(burst(&mut system, &head, &received), BURST);
}

#[test]
fn a_pool_grows_with_the_props_its_head_verified() {
  let mut system = system(&[("/pool/*", section("absent", ""))]);
  let (props, _) = recorder();
  let router = RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 1, router_dispatcher: None };
  let head = system.actor_of_named(props.with_router(router), "pool").unwrap();
  head.tell(AdjustPoolSize::new(2), system.dead_letters());
  let ask = head.ask(GetRoutees);
  system.run_until_idle();
  let reply = ask.try_await_result(Duration::from_secs(1)).expect("the pool answers");
  assert_eq!(reply.downcast_ref::<Routees>().unwrap().routees().len(), 3);
}
