// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

mod support {
  mod extension_property;
  mod extension_registration;
  mod extension_registry_host;
  mod extension_registry_live;
  mod extension_startup_probe;
  mod split_mix64;

  pub(super) use extension_registry_host::Boundary;
  pub(super) use extension_registry_live::{Creator, Entry, LiveReplay, Registry, Reply, Wait};
  pub(super) use extension_startup_probe::StartupProbe;
}

use std::iter::repeat_n;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  CoordinatedShutdown, CoordinatedShutdownId,
};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId};
use fraktor_actor_kernel::library_extension;
use itf::from_str;
use serde::Deserialize;
use support::{Boundary, Creator, Entry, LiveReplay, Registry, Reply, StartupProbe, Wait};

const LINKED_SYSTEM: &str = "extension-linked-mbt";
static LINKED_ATTEMPTS: AtomicUsize = AtomicUsize::new(0);

struct LinkedId;

impl Extension for LinkedId {}

impl ExtensionId for LinkedId {
  type Ext = LinkedId;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<LinkedId, ExtensionError> {
    if system.name() == LINKED_SYSTEM {
      LINKED_ATTEMPTS.fetch_add(1, Ordering::SeqCst);
    }
    Ok(LinkedId)
  }
}

library_extension!(LinkedId);
library_extension!(LinkedId);

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Mode {
  #[default]
  Fresh,
  Live,
  Startup,
  LocalCoordinator,
  ForeignCoordinator,
}

#[derive(Debug, Default, Deserialize, Eq, PartialEq)]
struct Startup {
  attempted: Vec<u8>,
  failure: bool,
  terminated: bool,
}

#[derive(Debug, Default, Deserialize, Eq, PartialEq)]
struct Snapshot {
  mode: Mode,
  registry: Registry,
  startup: Startup,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  state: Snapshot,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct Traces {
  concurrent_registration_test: Vec<Step>,
  failed_registration_test: Vec<Step>,
  concurrent_lookup_test: Vec<Step>,
  concurrent_membership_test: Vec<Step>,
  anonymous_registration_test: Vec<Step>,
  anonymous_waiter_with_named_owner_test: Vec<Step>,
  unwound_registration_test: Vec<Step>,
  timed_out_registration_test: Vec<Step>,
  reentered_registration_test: Vec<Step>,
  reentry_failure_wakes_waiter_test: Vec<Step>,
  reentry_failure_survives_unwind_test: Vec<Step>,
  classic_against_weak_test: Vec<Step>,
  weak_against_classic_test: Vec<Step>,
  no_wait_signal_test: Vec<Step>,
  local_coordinator_registration_test: Vec<Step>,
  foreign_coordinator_registration_test: Vec<Step>,
  autoload_library_test: Vec<Step>,
  autoload_listed_test: Vec<Step>,
  duplicate_startup_test: Vec<Step>,
  listed_startup_failure_test: Vec<Step>,
  library_startup_failure_test: Vec<Step>,
}

impl Traces {
  fn runs(self) -> [(&'static str, Vec<Step>); 21] {
    [
      ("concurrentRegistrationTest", self.concurrent_registration_test),
      ("failedRegistrationTest", self.failed_registration_test),
      ("concurrentLookupTest", self.concurrent_lookup_test),
      ("concurrentMembershipTest", self.concurrent_membership_test),
      ("anonymousRegistrationTest", self.anonymous_registration_test),
      ("anonymousWaiterWithNamedOwnerTest", self.anonymous_waiter_with_named_owner_test),
      ("unwoundRegistrationTest", self.unwound_registration_test),
      ("timedOutRegistrationTest", self.timed_out_registration_test),
      ("reenteredRegistrationTest", self.reentered_registration_test),
      ("reentryFailureWakesWaiterTest", self.reentry_failure_wakes_waiter_test),
      ("reentryFailureSurvivesUnwindTest", self.reentry_failure_survives_unwind_test),
      ("classicAgainstWeakTest", self.classic_against_weak_test),
      ("weakAgainstClassicTest", self.weak_against_classic_test),
      ("noWaitSignalTest", self.no_wait_signal_test),
      ("localCoordinatorRegistrationTest", self.local_coordinator_registration_test),
      ("foreignCoordinatorRegistrationTest", self.foreign_coordinator_registration_test),
      ("autoloadLibraryTest", self.autoload_library_test),
      ("autoloadListedTest", self.autoload_listed_test),
      ("duplicateStartupTest", self.duplicate_startup_test),
      ("listedStartupFailureTest", self.listed_startup_failure_test),
      ("libraryStartupFailureTest", self.library_startup_failure_test),
    ]
  }
}

#[derive(Debug)]
struct Mismatch {
  frame: usize,
  action: String,
  model: Snapshot,
  runtime: Snapshot,
}

struct StartupReplay {
  system: Option<Box<ActorSystem>>,
  probe: StartupProbe,
}

impl StartupReplay {
  fn boot(library: &[u8], listed: &[u8]) -> Self {
    let probe = StartupProbe::default();
    let startup = probe.plan(library, listed);
    let result = ActorSystem::with_extensions("extension-startup-mbt", Arc::new(Boundary::default()), startup);
    let system = result.inspect_err(|error| assert_eq!(error, &StartupProbe::failure())).map(Box::new).ok();
    Self { system, probe }
  }

  fn observe(&self) -> Startup {
    let attempted = self.probe.attempts();
    if let Some(system) = &self.system {
      self.probe.assert_membership(system, &attempted);
      assert!(!system.is_terminated(), "successful startup returned a terminated system");
    }
    Startup { attempted, failure: self.system.is_none(), terminated: self.probe.terminated() }
  }
}

struct CoordinatorReplay {
  target: ActorSystem,
  mode: Mode,
  registered: Result<Arc<CoordinatedShutdown>, ExtensionError>,
  observed: Reply,
  factories: usize,
}

impl CoordinatorReplay {
  fn register(owned: bool) -> Self {
    let mut target = ActorSystem::new("coordinator-mbt", Arc::new(Boundary::default()));
    let mut foreign = (!owned).then(|| ActorSystem::new("coordinator-mbt", Arc::new(Boundary::default())));
    let coordinator = CoordinatedShutdownId.create_extension(foreign.as_mut().unwrap_or(&mut target)).unwrap();
    let mut factories = 0;
    let registered = target.downgrade().register_extension_with(&CoordinatedShutdownId, |_| {
      factories += 1;
      Ok(coordinator)
    });
    let mode = if owned { Mode::LocalCoordinator } else { Mode::ForeignCoordinator };
    Self { target, mode, registered, observed: Reply::None, factories }
  }

  fn retry(&mut self) {
    let result = self
      .target
      .downgrade()
      .register_extension_with(&CoordinatedShutdownId, |_| panic!("the coordinator's registration result is retained"));
    match (&self.registered, &result) {
      | (Ok(first), Ok(later)) => assert!(Arc::ptr_eq(first, later)),
      | (Err(first), Err(later)) => assert_eq!(first, later),
      | _ => {},
    }
    self.observed = Self::reply(&result);
  }

  fn observe(&self) -> Snapshot {
    let entry = match Self::reply(&self.target.extension(&CoordinatedShutdownId)) {
      | Reply::Instance(token) => Entry::Ready(token),
      | Reply::InitError(token) => Entry::Failed(token),
      | Reply::Unregistered => Entry::Empty,
      | other => panic!("unexpected coordinator lookup {other:?}"),
    };
    let registry = Registry {
      entry,
      owner: Self::reply(&self.registered),
      observed: self.observed,
      factories: self.factories,
      ..Registry::default()
    };
    Snapshot { mode: self.mode, registry, ..Snapshot::default() }
  }

  fn reply(result: &Result<Arc<CoordinatedShutdown>, ExtensionError>) -> Reply {
    match result {
      | Ok(_) => Reply::Instance(1),
      | Err(error) if error.cause_name() == "ExtensionSystemMismatch" => Reply::InitError(3),
      | Err(error) if error.cause_name() == "ExtensionNotRegistered" => Reply::Unregistered,
      | Err(other) => panic!("unexpected coordinator error {other}"),
    }
  }
}

#[derive(Default)]
enum Replay {
  #[default]
  Fresh,
  Live(Box<LiveReplay>),
  Coordinator(Box<CoordinatorReplay>),
  Startup(StartupReplay),
  Linked {
    system: Box<ActorSystem>,
    attempts_before: usize,
  },
}

impl Replay {
  fn apply(&mut self, action: &str, exercise_timeout: bool) {
    let (name, args) = action.split_once('(').map_or((action, ""), |(name, args)| {
      (name, args.strip_suffix(')').expect("closing parenthesis in trace action"))
    });
    match (name, args) {
      | ("init", "") => self.require_fresh(),
      | ("open", "") => {
        self.require_fresh();
        *self = Self::Live(Box::new(LiveReplay::new(exercise_timeout)));
      },
      | ("begin", creator) => self.live().begin(from_str(creator).expect("creator's execution context")),
      | ("queue", caller) => self.live().queue(from_str(caller).expect("contender's execution context")),
      | ("reenter", "") => self.live().reenter(),
      | ("complete", succeeds) => self.live().complete(from_str(succeeds).expect("factory outcome")),
      | ("unwind", "") => self.live().unwind(),
      | ("resolve", "") => self.live().resolve(),
      | ("expire", "") => self.live().expire(),
      | ("call", request) => self.live().call(from_str(request).expect("direct request")),
      | ("registerCoordinator", owned) => {
        self.require_fresh();
        *self = Self::Coordinator(Box::new(CoordinatorReplay::register(from_str(owned).expect("coordinator owner"))));
      },
      | ("retryCoordinator", "") => match self {
        | Self::Coordinator(coordinator) => coordinator.retry(),
        | _ => panic!("coordinator registration required"),
      },
      | ("boot", columns) => {
        self.require_fresh();
        let (library, listed): (Vec<u8>, Vec<u8>) = from_str(&format!("[{columns}]")).expect("startup columns");
        *self = Self::Startup(StartupReplay::boot(&library, &listed));
      },
      | ("bootLinked", "") => {
        self.require_fresh();
        let attempts_before = LINKED_ATTEMPTS.load(Ordering::SeqCst);
        let system = Box::new(ActorSystem::new(LINKED_SYSTEM, Arc::new(Boundary::default())));
        *self = Self::Linked { system, attempts_before };
      },
      | ("observeStartup", "") => {
        assert!(matches!(self, Self::Startup(_) | Self::Linked { .. }), "startup result required");
      },
      | _ => panic!("unknown extension registry action: {action}"),
    }
  }

  fn require_fresh(&self) {
    assert!(matches!(self, Self::Fresh), "system already started");
  }

  fn live(&mut self) -> &mut LiveReplay {
    match self {
      | Self::Live(live) => live,
      | _ => panic!("lazy registry action requires an open system"),
    }
  }

  fn observe(&mut self) -> Snapshot {
    match self {
      | Self::Fresh => Snapshot::default(),
      | Self::Live(live) => Snapshot { mode: Mode::Live, registry: live.observe(), ..Snapshot::default() },
      | Self::Coordinator(coordinator) => coordinator.observe(),
      | Self::Startup(startup) => Snapshot { mode: Mode::Startup, startup: startup.observe(), ..Snapshot::default() },
      | Self::Linked { system, attempts_before } => {
        assert!(system.has_extension(&LinkedId), "linked registration should install the extension at startup");
        assert!(system.extension(&LinkedId).is_ok(), "linked extension should be installed");
        let attempts = LINKED_ATTEMPTS.load(Ordering::SeqCst) - *attempts_before;
        let startup =
          Startup { attempted: repeat_n(1, attempts).collect(), failure: false, terminated: system.is_terminated() };
        Snapshot { mode: Mode::Startup, startup, ..Snapshot::default() }
      },
    }
  }
}

fn replay(steps: Vec<Step>) -> Result<(), Box<Mismatch>> {
  assert!(!steps.is_empty(), "empty trace");
  let exercise_timeout = steps.iter().any(|step| step.action == "expire");
  let mut replay = Replay::default();
  for (frame, step) in steps.into_iter().enumerate() {
    replay.apply(&step.action, exercise_timeout);
    let runtime = replay.observe();
    if runtime != step.state {
      return Err(Box::new(Mismatch { frame, action: step.action, model: step.state, runtime }));
    }
  }
  Ok(())
}

#[test]
fn extension_registry_replays_positive_runs() {
  let traces: Traces = from_str(include_str!("extension_registry_traces.json")).expect("positive traces");
  for (run, steps) in traces.runs() {
    if let Err(diff) = replay(steps) {
      panic!("{run} frame {} ({}): model {:?}, runtime {:?}", diff.frame, diff.action, diff.model, diff.runtime);
    }
  }
}

fn reject(steps: Vec<Step>, action: &str) -> Mismatch {
  let diff = replay(steps).expect_err("the mutant trace must disagree with the live system");
  assert_eq!(diff.action, action, "unexpected first mismatch: {diff:?}");
  *diff
}

fn single_run(fixture: &str, name: &str) -> Vec<Step> {
  let traces: Traces = from_str(fixture).expect("mutant traces");
  let mut runs = traces.runs().into_iter().filter(|(_, steps)| !steps.is_empty());
  let (run, steps) = runs.next().expect("mutant run");
  assert_eq!(run, name);
  assert!(runs.next().is_none(), "expected only the {name} run");
  steps
}

#[test]
fn extension_registry_rejects_negative_runs() {
  let steps =
    single_run(include_str!("extension_registry_duplicate_factory_traces.json"), "concurrentRegistrationTest");
  let mut diff = reject(steps, "resolve");
  assert_eq!(diff.runtime.registry.factories, 1);
  diff.runtime.registry.factories = 2;
  assert_eq!(diff.model, diff.runtime, "duplicate factory must differ solely in creation count");

  let steps = single_run(include_str!("extension_registry_retry_failed_factory_traces.json"), "failedRegistrationTest");
  let mut diff = reject(steps, "call(\"register\")");
  assert_eq!(diff.runtime.registry.factories, 1);
  assert_eq!(diff.runtime.registry.observed, Reply::InitError(1));
  diff.runtime.registry.factories = 2;
  diff.runtime.registry.observed = Reply::InitError(2);
  assert_eq!(diff.model, diff.runtime, "retry mutant must differ in creation count and error identity");

  let steps = single_run(include_str!("extension_registry_duplicate_startup_traces.json"), "duplicateStartupTest");
  let mut diff = reject(steps, "boot([1, 1, 3], [1, 4])");
  assert_eq!(diff.runtime.startup.attempted, [1, 3, 4]);
  diff.runtime.startup.attempted = vec![1, 1, 3, 1, 4];
  assert_eq!(diff.model, diff.runtime, "duplicate startup must differ solely in attempts");

  let traces: Traces = from_str(include_str!("extension_registry_skip_startup_termination_traces.json"))
    .expect("missing startup termination traces");
  let runs = traces.runs();
  assert_eq!(runs.iter().filter(|(_, steps)| !steps.is_empty()).count(), 2);
  for (run, steps) in runs.into_iter().filter(|(_, steps)| !steps.is_empty()) {
    let action = match run {
      | "listedStartupFailureTest" => "boot([1, 1, 3], [1, 2, 4])",
      | "libraryStartupFailureTest" => "boot([1, 2, 3], [1, 4])",
      | _ => panic!("unexpected startup failure run {run}"),
    };
    reject_skipped_termination(steps, action);
  }
  reject_broken_waiters();
  reject_broken_reentry();
  reject_foreign_coordinator();
}

fn reject_skipped_termination(steps: Vec<Step>, action: &str) {
  let mut diff = reject(steps, action);
  assert!(diff.runtime.startup.terminated);
  diff.runtime.startup.terminated = false;
  assert_eq!(diff.model, diff.runtime, "startup termination must differ solely in termination status");
}

fn reject_broken_waiters() {
  reject_waiter(
    include_str!("extension_registry_reject_anonymous_waiter_traces.json"),
    "anonymousRegistrationTest",
    "queue(\"anonymous\")",
  );
  reject_waiter(
    include_str!("extension_registry_ignore_context_id_traces.json"),
    "concurrentRegistrationTest",
    "queue(\"other\")",
  );

  let steps =
    single_run(include_str!("extension_registry_keep_unwound_reservation_traces.json"), "unwoundRegistrationTest");
  let mut diff = reject(steps, "unwind");
  assert_eq!(diff.runtime.registry.entry, Entry::Failed(0));
  diff.runtime.registry.entry = Entry::Creating(Creator::Anonymous);
  assert_eq!(diff.model, diff.runtime, "the unwound reservation survived its owner");

  let steps =
    single_run(include_str!("extension_registry_skip_unwind_notification_traces.json"), "unwoundRegistrationTest");
  let mut diff = reject(steps, "unwind");
  assert_eq!(diff.runtime.registry.queued, Wait::Notified);
  diff.runtime.registry.queued = Wait::Waiting;
  assert_eq!(diff.model, diff.runtime, "the waiter missed the unwind notification");
}

fn reject_waiter(fixture: &str, run: &str, action: &str) {
  let mut diff = reject(single_run(fixture, run), action);
  assert_eq!(diff.runtime.registry.queued, Wait::Waiting);
  assert_eq!(diff.runtime.registry.contender, Reply::None);
  diff.runtime.registry.queued = Wait::None;
  diff.runtime.registry.contender = Reply::InProgress;
  assert_eq!(diff.model, diff.runtime, "the model refused the waiter");
}

fn reject_broken_reentry() {
  let steps = single_run(
    include_str!("extension_registry_skip_reentry_notification_traces.json"),
    "reentryFailureWakesWaiterTest",
  );
  let mut diff = reject(steps, "reenter");
  assert_eq!(diff.runtime.registry.queued, Wait::Notified);
  assert_eq!(diff.runtime.registry.owner, Reply::None);
  diff.runtime.registry.queued = Wait::Waiting;
  assert_eq!(diff.model, diff.runtime, "re-entry must notify the waiter before the factory returns");

  let steps = single_run(
    include_str!("extension_registry_overwrite_reentry_failure_traces.json"),
    "reentryFailureWakesWaiterTest",
  );
  let mut diff = reject(steps, "complete(true)");
  assert_eq!(diff.runtime.registry.entry, Entry::Failed(2));
  assert_eq!(diff.runtime.registry.owner, Reply::InitError(2));
  diff.runtime.registry.entry = Entry::Ready(1);
  assert_eq!(diff.model, diff.runtime, "the factory result must preserve the published re-entry failure");
}

fn reject_foreign_coordinator() {
  let steps = single_run(
    include_str!("extension_registry_accept_foreign_coordinator_traces.json"),
    "foreignCoordinatorRegistrationTest",
  );
  let mut diff = reject(steps, "registerCoordinator(false)");
  assert_eq!(diff.runtime.registry.owner, Reply::InitError(3));
  assert_eq!(diff.runtime.registry.entry, Entry::Failed(3));
  diff.runtime.registry.owner = Reply::Instance(1);
  diff.runtime.registry.entry = Entry::Ready(1);
  assert_eq!(diff.model, diff.runtime, "a foreign coordinator must not be published as success");
}
