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

//! Integration tests for Pekko v2.0.0 built-in dispatchers
//! (`pekko.actor.internal-dispatcher`, `pekko.actor.default-blocking-io-dispatcher`)
//! and parent dispatcher inheritance (`..`, `Deploy.DispatcherSameAsParent`) (#1511).

use std::num::NonZeroUsize;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{CondvarSignalFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection, DISPATCHER_SAME_AS_PARENT};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, ActorCreationError, ConfigurationException, PoolKind, Props, RouterConfig,
};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID,
  INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;

const SYSTEM_NAME: &str = "BuiltinDispatcherSpec";
const CUSTOM_DISPATCHER: &str = "myapp.custom-dispatcher";
const TIMEOUT: Duration = Duration::from_secs(10);

struct ProbeThread(Arc<Mutex<mpsc::Sender<String>>>);

struct SpawnChild {
  props: Props,
  name: &'static str,
  reply: Arc<Mutex<mpsc::Sender<Result<ActorRef, ActorCreationError>>>>,
}

struct TestNode;

impl Actor for TestNode {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ProbeThread(tx)) = message.downcast_ref::<ProbeThread>() {
      let name = std::thread::current().name().unwrap_or("").to_string();
      tx.lock().unwrap().send(name).unwrap();
    } else if let Some(cmd) = message.downcast_ref::<SpawnChild>() {
      let res = context.actor_of(cmd.props.clone(), cmd.name);
      cmd.reply.lock().unwrap().send(res).unwrap();
    }
    Ok(())
  }
}

fn pooled_setup(sections: Vec<(String, DeploymentSection)>) -> ActorSystemSetup {
  let pool = || Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, pool(), Throughput::new(5))
    .with_executor(CUSTOM_DISPATCHER, pool(), Throughput::new(5));
  let deployer = Deployer::from_sections(sections).expect("valid deployer");
  ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .with_setup(deployer)
}

fn thread_name_of(system: &ActorSystem, actor: &ActorRef) -> String {
  let (tx, rx) = mpsc::channel();
  actor.tell(ProbeThread(Arc::new(Mutex::new(tx))), system.dead_letters());
  rx.recv_timeout(TIMEOUT).expect("actor replied with thread name")
}

fn spawn_under(
  system: &ActorSystem,
  parent: &ActorRef,
  props: Props,
  name: &'static str,
) -> Result<ActorRef, ActorCreationError> {
  let (tx, rx) = mpsc::channel();
  parent.tell(SpawnChild { props, name, reply: Arc::new(Mutex::new(tx)) }, system.dead_letters());
  rx.recv_timeout(TIMEOUT).expect("parent replied to spawn")
}

#[test]
fn builtin_internal_and_blocking_io_dispatchers_work_without_configuration() {
  let mut system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), pooled_setup(Vec::new()));

  let internal = system.lookup_dispatcher(INTERNAL_DISPATCHER_ID).expect("internal-dispatcher is built-in");
  assert_eq!(internal.id(), INTERNAL_DISPATCHER_ID);
  assert_eq!(internal.throughput(), Throughput::new(5));
  assert_eq!(system.internal_dispatcher(), internal);

  let blocking =
    system.lookup_dispatcher(DEFAULT_BLOCKING_IO_DISPATCHER_ID).expect("default-blocking-io-dispatcher is built-in");
  assert_eq!(blocking.id(), DEFAULT_BLOCKING_IO_DISPATCHER_ID);
  assert_eq!(blocking.throughput(), Throughput::new(1));

  let internal_actor = system.actor_of(Props::new(|| TestNode).with_dispatcher(INTERNAL_DISPATCHER_ID));
  let internal_thread = thread_name_of(&system, &internal_actor);
  assert!(
    internal_thread.starts_with(&format!("{SYSTEM_NAME}-{INTERNAL_DISPATCHER_ID}-")),
    "unexpected thread name: {internal_thread:?}"
  );

  let blocking_actor = system.actor_of(Props::new(|| TestNode).with_dispatcher(DEFAULT_BLOCKING_IO_DISPATCHER_ID));
  let blocking_thread = thread_name_of(&system, &blocking_actor);
  assert!(
    blocking_thread.starts_with(&format!("{SYSTEM_NAME}-{DEFAULT_BLOCKING_IO_DISPATCHER_ID}-")),
    "unexpected thread name: {blocking_thread:?}"
  );
}

#[test]
fn internal_dispatcher_can_be_aliased_to_default_dispatcher() {
  let mut dispatch_settings = DispatchSettings::new();
  dispatch_settings.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let setup = ActorSystemSetup::empty().with_setup(dispatch_settings);
  let system = ActorSystem::with_setup("InternalAliasSpec", Arc::new(ChannelBoundary::new()), setup);
  assert_eq!(system.internal_dispatcher().id(), DEFAULT_DISPATCHER_ID);
}

#[test]
fn dispatcher_same_as_parent_inherits_transitively_across_generations() {
  let mut system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), pooled_setup(Vec::new()));
  let parent = system.actor_of(Props::new(|| TestNode).with_dispatcher(DEFAULT_BLOCKING_IO_DISPATCHER_ID));
  let child =
    spawn_under(&system, &parent, Props::new(|| TestNode).with_dispatcher(DISPATCHER_SAME_AS_PARENT), "child")
      .expect("child inherits parent dispatcher");
  let grandchild =
    spawn_under(&system, &child, Props::new(|| TestNode).with_dispatcher(DISPATCHER_SAME_AS_PARENT), "grandchild")
      .expect("grandchild inherits child dispatcher");

  let expected_prefix = format!("{SYSTEM_NAME}-{DEFAULT_BLOCKING_IO_DISPATCHER_ID}-");
  let child_thread = thread_name_of(&system, &child);
  let grandchild_thread = thread_name_of(&system, &grandchild);
  assert!(child_thread.starts_with(&expected_prefix), "{child_thread:?}");
  assert!(grandchild_thread.starts_with(&expected_prefix), "{grandchild_thread:?}");
}

#[test]
fn deployment_same_as_parent_overrides_props_and_empty_deploy_rejects_unexpanded_props() {
  let sections = vec![
    (
      "/parent/inherit-from-deploy".to_string(),
      DeploymentSection { dispatcher: DISPATCHER_SAME_AS_PARENT.to_string(), ..DeploymentSection::default() },
    ),
    (
      "/parent/empty-deploy".to_string(),
      DeploymentSection { dispatcher: String::new(), ..DeploymentSection::default() },
    ),
  ];
  let mut system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), pooled_setup(sections));
  let parent = system
    .try_actor_of(Props::new(|| TestNode).with_dispatcher(INTERNAL_DISPATCHER_ID), Some("parent"))
    .expect("parent spawned");

  let inherited =
    spawn_under(&system, &parent, Props::new(|| TestNode).with_dispatcher(CUSTOM_DISPATCHER), "inherit-from-deploy")
      .expect("deploy '..' overrides props");
  let inherited_thread = thread_name_of(&system, &inherited);
  assert!(inherited_thread.starts_with(&format!("{SYSTEM_NAME}-{INTERNAL_DISPATCHER_ID}-")), "{inherited_thread:?}");

  let refused =
    spawn_under(&system, &parent, Props::new(|| TestNode).with_dispatcher(DISPATCHER_SAME_AS_PARENT), "empty-deploy")
      .expect_err("deploy without dispatcher leaves props '..' unexpanded");
  assert!(refused.is::<ConfigurationException>(), "expected ConfigurationException, got {refused:?}");
}

#[test]
fn user_guardian_with_same_as_parent_falls_back_to_default_dispatcher() {
  let system = ActorSystem::with_guardian(
    SYSTEM_NAME,
    Arc::new(ChannelBoundary::new()),
    pooled_setup(Vec::new()),
    Props::new(|| TestNode).with_dispatcher(DISPATCHER_SAME_AS_PARENT),
  );
  let guardian = system.guardian().clone();
  let guardian_thread = thread_name_of(&system, &guardian);
  assert!(guardian_thread.starts_with(&format!("{SYSTEM_NAME}-{DEFAULT_DISPATCHER_ID}-")), "{guardian_thread:?}");
}

#[test]
fn pool_routee_with_same_as_parent_inherits_router_head_dispatcher() {
  let mut system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), pooled_setup(Vec::new()));
  let router = RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(INTERNAL_DISPATCHER_ID);
  let pool = system
    .try_actor_of(
      Props::new(|| TestNode).with_dispatcher(DISPATCHER_SAME_AS_PARENT).with_router(router),
      Some("routed-pool"),
    )
    .expect("pool with '..' routee inherits router dispatcher");
  let routee_thread = thread_name_of(&system, &pool);
  assert!(
    routee_thread.starts_with(&format!("{SYSTEM_NAME}-{INTERNAL_DISPATCHER_ID}-")),
    "expected routee to run on router head dispatcher {INTERNAL_DISPATCHER_ID}, got {routee_thread:?}"
  );
}
