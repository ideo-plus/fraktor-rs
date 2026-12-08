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

//! Ports of Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala`.
//!
//! The original tells the dispatchers apart by the name of the thread an
//! actor runs on. A system runs its actors on the calling thread until
//! the thread pool dispatchers arrive, so the port gives each dispatcher
//! its own mailbox kind and observes the order and the drops of the
//! delivery instead. The mailbox kind is only on the dispatcher, never in
//! a mailbox section, so the delivery changes only when the dispatcher
//! chosen for the actor changes.

use core::error::Error;
use std::num::NonZeroUsize;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{CondvarSignalFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection, NumberOfInstances, RouterSelection};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxDefinition, MailboxKind};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, ActorCreationError, ActorIdentity, ConfigurationException, FromConfig, Identify, Props,
};
use fraktor_actor_kernel::kernel::dispatch::{
  ControlMessage, DispatcherConfig, DispatcherExecutorSettings, DispatcherKind, DispatcherPrerequisites, Dispatchers,
  Throughput, DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorConfig, DispatcherExecutorFactory, ForkJoinExecutorConfig,
};

const MY_DISPATCHER: &str = "myapp.mydispatcher";
const THREAD_POOL_DISPATCHER: &str = "myapp.thread-pool-dispatcher";
const PINNED_DISPATCHER: &str = "myapp.my-pinned-dispatcher";
const BALANCING_DISPATCHER: &str = "myapp.balancing-dispatcher";
const ALIASED_DISPATCHER: &str = "myapp.my-aliased-dispatcher";
const MISSING_ALIASED_DISPATCHER: &str = "myapp.missing-aliased-dispatcher";
const MISSING_DISPATCHER: &str = "myapp.missing-dispatcher";

/// What `myapp.mydispatcher` delivers: its control aware mailbox puts
/// the control message first.
const BY_MY_DISPATCHER: [&str; 3] = ["control", "first", "last"];
/// What the pinned dispatcher delivers: its mailbox holds one message.
const BY_PINNED_DISPATCHER: [&str; 1] = ["first"];
/// What the default dispatcher delivers: the messages in sending order.
const BY_DEFAULT_DISPATCHER: [&str; 3] = ["first", "control", "last"];

type Received = Arc<Mutex<Vec<&'static str>>>;

struct Control;
impl ControlMessage for Control {}

struct Recorder {
  received: Received,
}

impl Actor for Recorder {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) {
    if message.is::<Control>() {
      self.received.lock().unwrap().push("control");
    } else if let Some(&text) = message.downcast_ref::<&'static str>() {
      self.received.lock().unwrap().push(text);
    }
  }
}

fn settings() -> DispatchSettings {
  let mut settings = DispatchSettings::new();
  settings
    .set_dispatcher_mailbox_kind(MY_DISPATCHER, MailboxKind::UnboundedControlAware)
    .define_dispatcher(PINNED_DISPATCHER, MailboxDefinition::bounded(1, 0))
    .set_dispatcher_mailbox_kind(PINNED_DISPATCHER, MailboxKind::Bounded)
    .alias_dispatcher(ALIASED_DISPATCHER, MY_DISPATCHER)
    .alias_dispatcher(MISSING_ALIASED_DISPATCHER, MISSING_DISPATCHER);
  settings
}

fn dispatchers() -> Dispatchers {
  let configs = [
    (MY_DISPATCHER, DispatcherKind::ForkJoin),
    (THREAD_POOL_DISPATCHER, DispatcherKind::ForkJoin),
    (PINNED_DISPATCHER, DispatcherKind::Pinned),
    (BALANCING_DISPATCHER, DispatcherKind::Balancing),
  ];
  Dispatchers::new(configs.into_iter().map(|(id, kind)| DispatcherConfig::new(id, kind)).collect())
}

fn deployer() -> Deployer {
  let sections = [
    ("/echo1".to_string(), DeploymentSection { dispatcher: MY_DISPATCHER.into(), ..DeploymentSection::default() }),
    ("/echo2".to_string(), DeploymentSection { dispatcher: MY_DISPATCHER.into(), ..DeploymentSection::default() }),
    (
      "/pool1".to_string(),
      DeploymentSection {
        router: RouterSelection::RandomPool,
        nr_of_instances: NumberOfInstances::Value(3),
        pool_dispatcher_given: true,
        pool_dispatcher: Some(
          DispatcherExecutorSettings::new().with_executor(DispatcherExecutorConfig::fork_join(
            ForkJoinExecutorConfig::new()
              .with_parallelism_min(NonZeroUsize::new(3).expect("three threads"))
              .with_parallelism_max(NonZeroUsize::new(3).expect("three threads")),
          )),
        ),
        ..DeploymentSection::default()
      },
    ),
    (
      "/wild/*".to_string(),
      DeploymentSection {
        router: RouterSelection::RandomPool,
        nr_of_instances: NumberOfInstances::Value(2),
        pool_dispatcher_given: true,
        ..DeploymentSection::default()
      },
    ),
  ];
  Deployer::from_sections(sections).expect("the deployments of the spec are valid")
}

fn system() -> ActorSystem {
  let setup = ActorSystemSetup::empty().with_setup(settings()).with_setup(dispatchers()).with_setup(deployer());
  let system = ActorSystem::with_setup("DispatchersSpec", Arc::new(ChannelBoundary::new()), setup);
  system.register_control_message::<Control>();
  system
}

fn recorder() -> (Props, Received) {
  let received = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&received);
  (Props::new(move || Recorder { received: Arc::clone(&sink) }), received)
}

/// Creates the actor from `configure(props)` under `name` and returns what
/// it received from three messages sent before it ran.
fn delivered(configure: impl FnOnce(Props) -> Props, name: Option<&str>) -> Vec<&'static str> {
  let mut system = system();
  let (props, received) = recorder();
  let actor = system.try_actor_of(configure(props), name).expect("the dispatcher of the spec is configured");
  send_three(&actor);
  system.run_until_idle();
  let delivered = std::mem::take(&mut *received.lock().unwrap());
  delivered
}

fn send_three(actor: &ActorRef) {
  actor.tell("first", actor.clone());
  actor.tell(Control, actor.clone());
  actor.tell("last", actor.clone());
}

fn causes(error: &dyn Error) -> String {
  let mut text = error.to_string();
  let mut source = error.source();
  while let Some(cause) = source {
    text.push_str(" / ");
    text.push_str(&cause.to_string());
    source = cause.source();
  }
  text
}

fn assert_configuration_error(dispatcher: &str) -> ActorCreationError {
  let mut system = system();
  let (props, _) = recorder();
  let error = system.try_actor_of(props.with_dispatcher(dispatcher), None).expect_err("the dispatcher is missing");
  assert!(error.is::<ConfigurationException>(), "expected a ConfigurationException, got {error:?}");
  assert!(error.to_string().contains(dispatcher), "{error}");
  error
}

// Original L172-176 ("complain about missing config"). The original looks
// the id up on `Dispatchers`; the port has no lookup yet (#256) and sees
// the same ConfigurationException where the creation verifies the id.
#[test]
fn complain_about_missing_config() {
  assert_configuration_error("myapp.other-dispatcher");
}

// Original L194-197 ("get the correct types of dispatchers"). The original
// builds one dispatcher per `type` and compares their classes; the port
// creates an actor on one id per type and compares the kind the system
// resolved for its dispatcher.
#[test]
fn get_the_correct_types_of_dispatchers() {
  let types_and_kinds = [("PinnedDispatcher", DispatcherKind::Pinned), ("Dispatcher", DispatcherKind::ForkJoin)];
  let all_dispatchers =
    Dispatchers::new(types_and_kinds.iter().map(|&(id, kind)| DispatcherConfig::new(id, kind)).collect());
  let setup = ActorSystemSetup::empty().with_setup(all_dispatchers);
  let mut system = ActorSystem::with_setup("DispatchersSpec", Arc::new(ChannelBoundary::new()), setup);
  let parent = system.actor_of(Props::empty());
  system.run_until_idle();
  for (id, kind) in types_and_kinds {
    let handle = ActorHandle::new();
    system
      .downgrade()
      .try_spawn_test_actor(Some(&parent), Props::empty().with_dispatcher(id), None, handle.clone())
      .expect("the dispatcher of the type is configured");
    assert_eq!(handle.dispatcher_kind(), Some(kind), "{id}");
  }
}

// Original L211-215 ("complain about missing aliased dispatchers"). The
// cause names the missing target, so the refusal comes from resolving the
// alias and not from an id that was never registered.
#[test]
fn complain_about_missing_aliased_dispatchers() {
  let error = assert_configuration_error(MISSING_ALIASED_DISPATCHER);
  assert!(causes(&error).contains(MISSING_DISPATCHER), "{error:?}");
}

// Positive control for the missing alias case: an alias whose target is
// configured creates the actor on the target dispatcher.
#[test]
fn an_alias_of_a_configured_dispatcher_delivers_by_its_target() {
  assert_eq!(delivered(|props| props.with_dispatcher(ALIASED_DISPATCHER), None), BY_MY_DISPATCHER);
}

// Original L273-275 ("use dispatcher in deployment config").
#[test]
fn use_dispatcher_in_deployment_config() {
  assert_eq!(delivered(|props| props, Some("echo1")), BY_MY_DISPATCHER);
}

// Original L277-280 ("use dispatcher in deployment config, trumps code").
#[test]
fn use_dispatcher_in_deployment_config_trumps_code() {
  assert_eq!(delivered(|props| props.with_dispatcher(PINNED_DISPATCHER), Some("echo2")), BY_MY_DISPATCHER);
}

// Negative control for the two deployment cases: without a section, the
// actor gets the default dispatcher, so a creation that ignored the
// section would fail `use_dispatcher_in_deployment_config`.
#[test]
fn without_a_section_the_default_dispatcher_delivers() {
  assert_eq!(delivered(|props| props, Some("no-section")), BY_DEFAULT_DISPATCHER);
}

// Negative control for the trumps-code case: without a section, the
// dispatcher of the code is used, so a creation that let the code win
// over the section would fail `use_dispatcher_in_deployment_config_trumps_code`.
#[test]
fn without_a_section_the_dispatcher_of_the_code_delivers() {
  assert_eq!(delivered(|props| props.with_dispatcher(PINNED_DISPATCHER), Some("no-section")), BY_PINNED_DISPATCHER);
}

// Negative control for the observation itself: naming the dispatcher in
// code gives the same delivery as the section, so the delivery shows the
// dispatcher and not the path.
#[test]
fn the_dispatcher_named_in_code_delivers_the_same_as_the_section() {
  assert_eq!(delivered(|props| props.with_dispatcher(MY_DISPATCHER), Some("no-section")), BY_MY_DISPATCHER);
}

/// The dispatchers of the spec on pools of threads, as Pekko's dispatchers
/// are (#256): `myapp.mydispatcher` has throughput 17, as in the spec's
/// configuration, and the pinned dispatcher gives each actor a thread.
fn pooled_system() -> ActorSystem {
  let pool = || Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let pooled = dispatchers()
    .with_executor(DEFAULT_DISPATCHER_ID, pool(), Throughput::new(5))
    .with_executor(MY_DISPATCHER, pool(), Throughput::new(17))
    .with_executor(THREAD_POOL_DISPATCHER, pool(), Throughput::new(5))
    .with_pinned(PINNED_DISPATCHER, pool());
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(settings())
    .with_setup(pooled)
    .with_setup(deployer());
  ActorSystem::with_setup("DispatchersSpec", Arc::new(ChannelBoundary::new()), setup)
}

#[test]
fn use_defined_properties() {
  let dispatcher = pooled_system().lookup_dispatcher(MY_DISPATCHER).expect("the dispatcher is configured");
  assert_eq!(dispatcher.throughput(), Throughput::new(17));
}

#[test]
fn use_specific_id() {
  let dispatcher = pooled_system().lookup_dispatcher(MY_DISPATCHER).expect("the dispatcher is configured");
  assert_eq!(dispatcher.id(), MY_DISPATCHER);
}

#[test]
fn have_only_one_default_dispatcher() {
  let system = pooled_system();
  let dispatcher = system.lookup_dispatcher(DEFAULT_DISPATCHER_ID).expect("the default dispatcher is configured");
  assert_eq!(dispatcher, system.dispatcher());
}

#[test]
fn provide_lookup_of_dispatchers_by_id() {
  let system = pooled_system();
  let d1 = system.lookup_dispatcher(MY_DISPATCHER).expect("the dispatcher is configured");
  let d2 = system.lookup_dispatcher(MY_DISPATCHER).expect("the dispatcher is configured");
  assert_eq!(d1, d2);
}

#[test]
fn provide_lookup_of_aliased_dispatchers() {
  let system = pooled_system();
  let d1 = system.lookup_dispatcher(MY_DISPATCHER).expect("the dispatcher is configured");
  let d2 = system.lookup_dispatcher(ALIASED_DISPATCHER).expect("the alias is configured");
  assert_eq!(d1, d2);
}

// Negative control for the lookups: a dispatcher the system does not know
// is refused, and an alias that leads nowhere too.
#[test]
fn a_lookup_of_a_missing_dispatcher_is_refused() {
  let system = pooled_system();
  assert!(system.lookup_dispatcher(MISSING_DISPATCHER).is_err());
  assert!(system.lookup_dispatcher(MISSING_ALIASED_DISPATCHER).is_err());
  assert_ne!(system.lookup_dispatcher(MY_DISPATCHER).ok(), Some(system.dispatcher()));
}

/// Mirrors `ThreadNameEcho`: answers with the name of the thread it runs on.
struct ThreadNameEcho {
  names: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for ThreadNameEcho {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {
    let name = std::thread::current().name().unwrap_or("").to_string();
    self.names.lock().unwrap().send(name).unwrap();
  }
}

/// Asks an echo on `dispatcher` (the default one for `None`) for its thread
/// name, and checks it is `DispatchersSpec-<expected>-<n>` as
/// `dispatcherThreadName` matches it.
fn assert_thread_name(dispatcher: Option<&str>, expected: &str) {
  let mut system = pooled_system();
  let (names, named) = mpsc::channel();
  let names = Arc::new(Mutex::new(names));
  let props = Props::new(move || ThreadNameEcho { names: Arc::clone(&names) });
  let props = match dispatcher {
    | Some(dispatcher) => props.with_dispatcher(dispatcher),
    | None => props,
  };
  let echo = system.actor_of(props);
  echo.tell("what's the name?", system.dead_letters());
  let name = named.recv_timeout(Duration::from_secs(10)).expect("the echo answered");
  let prefix = format!("DispatchersSpec-{expected}-");
  let number = name.strip_prefix(&prefix).unwrap_or_else(|| panic!("{name:?} does not start with {prefix:?}"));
  assert!(
    !number.is_empty() && !number.starts_with('0') && number.chars().all(|c| c.is_ascii_digit()),
    "{name:?} does not end with a thread number"
  );
}

#[test]
fn include_system_name_and_dispatcher_id_in_thread_names_for_fork_join_executor() {
  assert_thread_name(Some(MY_DISPATCHER), MY_DISPATCHER);
}

#[test]
fn include_system_name_and_dispatcher_id_in_thread_names_for_thread_pool_executor() {
  assert_thread_name(Some(THREAD_POOL_DISPATCHER), THREAD_POOL_DISPATCHER);
}

#[test]
fn include_system_name_and_dispatcher_id_in_thread_names_for_default_dispatcher() {
  assert_thread_name(None, DEFAULT_DISPATCHER_ID);
}

#[test]
fn include_system_name_and_dispatcher_id_in_thread_names_for_pinned_dispatcher() {
  assert_thread_name(Some(PINNED_DISPATCHER), PINNED_DISPATCHER);
}

// Original L265-271 ("include system name and dispatcher id in thread names for balancing dispatcher").
#[test]
fn include_system_name_and_dispatcher_id_in_thread_names_for_balancing_dispatcher() {
  assert_thread_name(Some(BALANCING_DISPATCHER), BALANCING_DISPATCHER);
}

// Original L282-291 ("use pool-dispatcher router of deployment config").
#[test]
fn use_pool_dispatcher_router_of_deployment_config() {
  let mut system = pooled_system();
  let (names, named) = mpsc::channel();
  let names = Arc::new(Mutex::new(names));
  let routee_props = Props::new(move || ThreadNameEcho { names: Arc::clone(&names) });
  let pool = system
    .try_actor_of(routee_props.with_from_config(FromConfig::default()), Some("pool1"))
    .expect("the pool router with pool-dispatcher is created");
  let identity =
    pool.ask(Identify::new(None::<()>)).try_await_result(Duration::from_secs(10)).expect("the pool answered");
  let routee = identity
    .downcast_ref::<ActorIdentity>()
    .expect("the answer is an ActorIdentity")
    .actor_ref()
    .expect("a routee replied")
    .clone();
  routee.tell("what's the name?", system.dead_letters());
  let name = named.recv_timeout(Duration::from_secs(10)).expect("the routee answered");
  let prefix = "DispatchersSpec-pekko.actor.deployment./pool1.pool-dispatcher-";
  let number = name.strip_prefix(prefix).unwrap_or_else(|| panic!("{name:?} does not start with {prefix:?}"));
  assert!(
    !number.is_empty() && !number.starts_with('0') && number.chars().all(|c| c.is_ascii_digit()),
    "{name:?} does not end with a thread number"
  );
}

// Negative control for #1754: a deployment section without `pool_dispatcher_given`
// does not configure `pekko.actor.deployment.<path>.pool-dispatcher`.
#[test]
fn deployment_without_pool_dispatcher_does_not_configure_pool_dispatcher() {
  let system = pooled_system();
  assert!(system.lookup_dispatcher("pekko.actor.deployment./echo1.pool-dispatcher").is_err());
  assert!(system.lookup_dispatcher("pekko.actor.deployment./pool1.pool-dispatcher").is_ok());
  assert!(system.lookup_dispatcher("pekko.actor.deployment./wild/a.pool-dispatcher").is_ok());
}

type RecordedPools = Arc<Mutex<Vec<(String, usize)>>>;

/// Wraps [`ThreadPoolExecutorFactory`] to record the resolved thread count of
/// each created pool while running actors on real worker threads (#2025).
struct ObservingFactory {
  default_threads: NonZeroUsize,
  inner: ThreadPoolExecutorFactory,
  created: RecordedPools,
}

impl ObservingFactory {
  fn new(default_threads: NonZeroUsize) -> (Arc<Self>, RecordedPools) {
    let created = Arc::new(Mutex::new(Vec::new()));
    let factory = Arc::new(Self {
      default_threads,
      inner: ThreadPoolExecutorFactory::new(default_threads),
      created: Arc::clone(&created),
    });
    (factory, created)
  }
}

impl DispatcherExecutorFactory for ObservingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.created.lock().unwrap().push((name.to_string(), self.default_threads.get()));
    self.inner.create(name)
  }

  fn create_with_config(&self, name: &str, config: &DispatcherExecutorConfig) -> Box<dyn DispatcherExecutor> {
    let threads = ThreadPoolExecutorFactory::threads_for_config(config).get();
    self.created.lock().unwrap().push((name.to_string(), threads));
    self.inner.create_with_config(name, config)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.created.lock().unwrap().push((name.to_string(), 1));
    self.inner.create_pinned(name)
  }
}

fn echo_thread_name(system: &mut ActorSystem, dispatcher: &str) -> String {
  let (names, named) = mpsc::channel();
  let names = Arc::new(Mutex::new(names));
  let actor =
    system.actor_of(Props::new(move || ThreadNameEcho { names: Arc::clone(&names) }).with_dispatcher(dispatcher));
  actor.tell("ping", system.dead_letters());
  named.recv_timeout(Duration::from_secs(10)).expect("echo answered")
}

// #2025: a deployment `pool-dispatcher` section builds its pool with its own
// parallelism and throughput instead of copying the default dispatcher's.
#[test]
fn pool_dispatcher_uses_its_own_parallelism_and_throughput() {
  let (factory, created) = ObservingFactory::new(NonZeroUsize::new(1).expect("one thread"));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
  let pool_settings = DispatcherExecutorSettings::new()
    .with_executor(DispatcherExecutorConfig::fork_join(
      ForkJoinExecutorConfig::new()
        .with_parallelism_min(NonZeroUsize::new(3).expect("three"))
        .with_parallelism_max(NonZeroUsize::new(3).expect("three")),
    ))
    .with_throughput(Throughput::new(11));
  let deployer = Deployer::from_sections([(
    "/pool1".to_string(),
    DeploymentSection {
      router: RouterSelection::RandomPool,
      nr_of_instances: NumberOfInstances::Value(3),
      pool_dispatcher: Some(pool_settings),
      ..DeploymentSection::default()
    },
  )])
  .expect("deployment is valid");
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .with_setup(deployer);
  let mut system = ActorSystem::with_setup("PoolParams", Arc::new(ChannelBoundary::new()), setup);
  let pool_disp = "pekko.actor.deployment./pool1.pool-dispatcher";
  assert_eq!(system.lookup_dispatcher(pool_disp).expect("pool-dispatcher").throughput(), Throughput::new(11));
  let thread_name = echo_thread_name(&mut system, pool_disp);
  assert!(thread_name.starts_with("PoolParams-pekko.actor.deployment./pool1.pool-dispatcher-"), "{thread_name:?}");
  let recorded = created.lock().unwrap();
  assert!(
    recorded
      .iter()
      .any(|(name, threads)| name == "PoolParams-pekko.actor.deployment./pool1.pool-dispatcher" && *threads == 3),
    "expected 3 threads for pool-dispatcher, got {recorded:?}"
  );
}

// #2025: config-only dispatchers defined in `Dispatchers::new` or
// `DispatchSettings` apply their own executor parallelism and throughput, while
// dispatchers without overrides still inherit the default dispatcher's values.
#[test]
fn config_only_dispatchers_apply_own_executor_params_and_fallback_when_unset() {
  let (factory, created) = ObservingFactory::new(NonZeroUsize::new(1).expect("one thread"));
  let from_new = "myapp.from-new";
  let from_settings = "myapp.from-settings";
  let inherited = "myapp.inherited";
  let dispatchers = Dispatchers::new(vec![
    DispatcherConfig::new(from_new, DispatcherKind::ForkJoin)
      .with_executor(DispatcherExecutorConfig::fixed_pool(NonZeroUsize::new(3).expect("three")))
      .with_throughput(Throughput::new(13)),
    DispatcherConfig::new(inherited, DispatcherKind::ForkJoin),
  ])
  .with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
  let mut settings = DispatchSettings::new();
  settings.set_dispatcher_executor_settings(
    from_settings,
    DispatcherExecutorSettings::new()
      .with_executor(DispatcherExecutorConfig::fork_join(
        ForkJoinExecutorConfig::new()
          .with_parallelism_min(NonZeroUsize::new(2).expect("two"))
          .with_parallelism_max(NonZeroUsize::new(2).expect("two")),
      ))
      .with_throughput(Throughput::new(19)),
  );
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(settings)
    .with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("ConfigParams", Arc::new(ChannelBoundary::new()), setup);

  assert_eq!(system.lookup_dispatcher(from_new).expect("from_new").throughput(), Throughput::new(13));
  assert_eq!(system.lookup_dispatcher(from_settings).expect("from_settings").throughput(), Throughput::new(19));
  assert_eq!(system.lookup_dispatcher(inherited).expect("inherited").throughput(), Throughput::new(5));

  assert!(echo_thread_name(&mut system, from_new).starts_with("ConfigParams-myapp.from-new-"));
  assert!(echo_thread_name(&mut system, from_settings).starts_with("ConfigParams-myapp.from-settings-"));
  assert_eq!(echo_thread_name(&mut system, inherited), "ConfigParams-myapp.inherited-1");

  let recorded = created.lock().unwrap();
  assert!(
    recorded.iter().any(|(name, threads)| name == "ConfigParams-myapp.from-new" && *threads == 3),
    "{recorded:?}"
  );
  assert!(
    recorded.iter().any(|(name, threads)| name == "ConfigParams-myapp.from-settings" && *threads == 2),
    "{recorded:?}"
  );
  assert!(
    recorded.iter().any(|(name, threads)| name == "ConfigParams-myapp.inherited" && *threads == 1),
    "{recorded:?}"
  );
}
