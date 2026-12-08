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

//! #1753, #1754: replays `crates/fraktor-actor/specs/dispatcher_fallback_executor.qnt`
//! traces on a real [`ActorSystem`] with a tracking [`DispatcherExecutorFactory`],
//! observing lazy fallback pool allocation, slot reuse, thread names, and
//! rejection of unconfigured deployment `pool-dispatcher` ids.

use std::num::NonZeroUsize;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{CondvarSignalFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection, NumberOfInstances, RouterSelection};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherExecutorSettings, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput,
  DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorConfig, DispatcherExecutorFactory, ForkJoinExecutorConfig,
};
use serde::Deserialize;

const SYSTEM_NAME: &str = "FallbackMbt";
const BALANCING_DISPATCHER: &str = "myapp.balancing-dispatcher";
const POOL_DISPATCHER: &str = "pekko.actor.deployment./pool1.pool-dispatcher";
const UNCONFIGURED_POOL_DISPATCHER: &str = "pekko.actor.deployment./echo1.pool-dispatcher";
const WAIT: Duration = Duration::from_secs(5);

#[derive(Deserialize, PartialEq, Debug)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
  balancing_slot: i64,
  pool_disp_slot: i64,
  balancing_parallelism: i64,
  balancing_throughput: i64,
  pool_disp_parallelism: i64,
  pool_disp_throughput: i64,
  next_slot: i64,
  last_lookup_ok: bool,
  last_pool_slot: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  balancing_inherits_default_executor_test: Vec<State>,
  pool_dispatcher_resolves_and_inherits_test: Vec<State>,
}

type CreatedPools = Arc<Mutex<Vec<(String, i64)>>>;

struct TrackingFactory {
  default_threads: NonZeroUsize,
  inner: ThreadPoolExecutorFactory,
  created: CreatedPools,
}

impl DispatcherExecutorFactory for TrackingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.created.lock().unwrap().push((name.to_string(), i64::try_from(self.default_threads.get()).expect("small")));
    self.inner.create(name)
  }

  fn create_with_config(&self, name: &str, config: &DispatcherExecutorConfig) -> Box<dyn DispatcherExecutor> {
    let threads = ThreadPoolExecutorFactory::threads_for_config(config).get();
    self.created.lock().unwrap().push((name.to_string(), i64::try_from(threads).expect("small")));
    self.inner.create_with_config(name, config)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.created.lock().unwrap().push((name.to_string(), 1));
    self.inner.create_pinned(name)
  }
}

struct ThreadNameEcho {
  names: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for ThreadNameEcho {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {
    let name = std::thread::current().name().unwrap_or("").to_string();
    self.names.lock().unwrap().send(name).unwrap();
  }
}

fn make_system() -> (ActorSystem, CreatedPools) {
  let created = Arc::new(Mutex::new(Vec::new()));
  let default_threads = NonZeroUsize::new(1).expect("one thread");
  let factory = Arc::new(TrackingFactory {
    default_threads,
    inner: ThreadPoolExecutorFactory::new(default_threads),
    created: Arc::clone(&created),
  });
  let dispatchers = Dispatchers::new(vec![DispatcherConfig::new(BALANCING_DISPATCHER, DispatcherKind::Balancing)])
    .with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
  let pool_settings = DispatcherExecutorSettings::new()
    .with_executor(DispatcherExecutorConfig::fork_join(
      ForkJoinExecutorConfig::new()
        .with_parallelism_min(NonZeroUsize::new(3).expect("three"))
        .with_parallelism_max(NonZeroUsize::new(3).expect("three")),
    ))
    .with_throughput(Throughput::new(11));
  let deployer = Deployer::from_sections([
    (
      "/pool1".to_string(),
      DeploymentSection {
        router: RouterSelection::RandomPool,
        nr_of_instances: NumberOfInstances::Value(2),
        pool_dispatcher: Some(pool_settings),
        ..DeploymentSection::default()
      },
    ),
    ("/echo1".to_string(), DeploymentSection::default()),
  ])
  .expect("the deployments are valid");
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .with_setup(deployer);
  let system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup);
  (system, created)
}

fn slot_of(created: &[(String, i64)], dispatcher_id: &str) -> i64 {
  let target = format!("{SYSTEM_NAME}-{dispatcher_id}");
  created.iter().position(|(name, _)| name == &target).map_or(0, |index| i64::try_from(index + 1).expect("small index"))
}

fn parallelism_of(created: &[(String, i64)], dispatcher_id: &str) -> i64 {
  let target = format!("{SYSTEM_NAME}-{dispatcher_id}");
  created.iter().find_map(|(name, threads)| (name == &target).then_some(*threads)).unwrap_or(0)
}

fn spawn_and_check_thread(system: &mut ActorSystem, dispatcher_id: &str) -> bool {
  let (tx, rx) = mpsc::channel();
  let props =
    Props::new(move || ThreadNameEcho { names: Arc::new(Mutex::new(tx.clone())) }).with_dispatcher(dispatcher_id);
  let Ok(actor) = system.try_actor_of(props, None) else {
    return false;
  };
  actor.tell("ping", system.dead_letters());
  let name = rx.recv_timeout(WAIT).expect("actor ran on inherited pool");
  let expected_prefix = format!("{SYSTEM_NAME}-{dispatcher_id}-");
  let number =
    name.strip_prefix(&expected_prefix).unwrap_or_else(|| panic!("expected prefix {expected_prefix:?}, got {name:?}"));
  assert!(
    !number.is_empty() && !number.starts_with('0') && number.chars().all(|c| c.is_ascii_digit()),
    "expected positive thread number after {expected_prefix:?}, got {name:?}"
  );
  true
}

fn difference(states: &[State]) -> Option<String> {
  let (mut system, created) = make_system();
  let mut last_lookup_ok = true;
  let mut last_pool_slot = 0;
  for state in states {
    match state.action.as_str() {
      | "init" => {},
      | "spawnBalancing" => {
        last_lookup_ok = spawn_and_check_thread(&mut system, BALANCING_DISPATCHER);
        let guard = created.lock().unwrap();
        last_pool_slot = slot_of(&guard, BALANCING_DISPATCHER);
      },
      | "spawnPoolDispatcher" => {
        last_lookup_ok = spawn_and_check_thread(&mut system, POOL_DISPATCHER);
        let guard = created.lock().unwrap();
        last_pool_slot = slot_of(&guard, POOL_DISPATCHER);
      },
      | "lookupUnconfiguredPoolDispatcher" => {
        last_lookup_ok = system.lookup_dispatcher(UNCONFIGURED_POOL_DISPATCHER).is_ok();
        last_pool_slot = 0;
      },
      | other => panic!("the replay has no action {other}"),
    }
    let guard = created.lock().unwrap();
    let balancing_slot = slot_of(&guard, BALANCING_DISPATCHER);
    let pool_disp_slot = slot_of(&guard, POOL_DISPATCHER);
    let balancing_parallelism = parallelism_of(&guard, BALANCING_DISPATCHER);
    let pool_disp_parallelism = parallelism_of(&guard, POOL_DISPATCHER);
    let next_slot = i64::try_from(guard.len() + 1).expect("small count");
    drop(guard);
    let balancing_throughput = if balancing_slot > 0 {
      i64::from(system.lookup_dispatcher(BALANCING_DISPATCHER).expect("balancing").throughput().messages())
    } else {
      0
    };
    let pool_disp_throughput = if pool_disp_slot > 0 {
      i64::from(system.lookup_dispatcher(POOL_DISPATCHER).expect("pool-dispatcher").throughput().messages())
    } else {
      0
    };
    let seen = State {
      action: state.action.clone(),
      balancing_slot,
      pool_disp_slot,
      balancing_parallelism,
      balancing_throughput,
      pool_disp_parallelism,
      pool_disp_throughput,
      next_slot,
      last_lookup_ok,
      last_pool_slot,
    };
    if &seen != state {
      return Some(format!("after {}: the trace has {state:?}, the system {seen:?}", state.action));
    }
  }
  None
}

fn decode(fixture: &str) -> Traces {
  itf::from_str::<Traces>(fixture).expect("decode the dispatcher fallback executor traces")
}

#[test]
fn dispatcher_fallback_executor_replays_the_selected_runs() {
  let traces = decode(include_str!("dispatcher_fallback_executor_traces.json"));
  if let Some(diff) = difference(&traces.balancing_inherits_default_executor_test) {
    panic!("balancingInheritsDefaultExecutorTest: {diff}");
  }
  if let Some(diff) = difference(&traces.pool_dispatcher_resolves_and_inherits_test) {
    panic!("poolDispatcherResolvesAndInheritsTest: {diff}");
  }
}

#[test]
fn dispatcher_fallback_executor_rejects_no_fallback_for_balancing() {
  let traces = decode(include_str!("dispatcher_fallback_executor_no_fallback_for_balancing_traces.json"));
  let diff = difference(&traces.balancing_inherits_default_executor_test);
  assert!(diff.as_deref().is_some_and(|text| text.starts_with("after spawnBalancing")), "{diff:?}");
}

#[test]
fn dispatcher_fallback_executor_rejects_pool_dispatcher_not_configured() {
  let traces = decode(include_str!("dispatcher_fallback_executor_pool_dispatcher_not_configured_traces.json"));
  let diff = difference(&traces.pool_dispatcher_resolves_and_inherits_test);
  assert!(diff.as_deref().is_some_and(|text| text.starts_with("after spawnPoolDispatcher")), "{diff:?}");
}

#[test]
fn dispatcher_fallback_executor_rejects_pool_dispatcher_ignores_own_params() {
  let traces = decode(include_str!("dispatcher_fallback_executor_pool_dispatcher_ignores_own_params_traces.json"));
  let diff = difference(&traces.pool_dispatcher_resolves_and_inherits_test);
  assert!(diff.as_deref().is_some_and(|text| text.starts_with("after spawnPoolDispatcher")), "{diff:?}");
}
