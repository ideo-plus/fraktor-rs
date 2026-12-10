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

//! Replays `classic_actor_system_to_typed.qnt` through two live systems.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::ready;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Weak};
use std::thread;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdownId;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem as ClassicActorSystem, TerminationFuture};
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId};
use fraktor_actor_typed::actor_system::ActorSystem;
use fraktor_actor_typed::adapter::{ClassicActorSystemOps, TypedActorSystemOps};
use serde::Deserialize;
use serde_json::from_str;

type TypedSystem = ActorSystem<Infallible>;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  adapter: usize,
  owner: bool,
  held: bool,
  requested: bool,
  terminated: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  systems: BTreeMap<String, Observation>,
}

#[derive(Debug)]
struct Mismatch {
  step: usize,
  action: String,
  system: String,
  expected: Observation,
  actual: Observation,
}

struct LiveSystem {
  owner: Option<ClassicActorSystem>,
  held: Option<Arc<TypedSystem>>,
  adapter: Weak<TypedSystem>,
  generations: usize,
  uid: i64,
  requested: bool,
  terminated: TerminationFuture,
}

impl LiveSystem {
  fn new() -> Self {
    let owner = ClassicActorSystem::new("AdapterMBT", Arc::new(ChannelBoundary::new()));
    let terminated = owner.when_terminated();
    let uid = owner.uid();
    Self { owner: Some(owner), held: None, adapter: Weak::new(), generations: 0, uid, requested: false, terminated }
  }

  fn act(&mut self, action: &str) {
    match action {
      | "adapt" => {
        let view = self.owner.as_ref().expect("the classic owner is alive").to_typed();
        self.remember(view);
      },
      | "roundTrip" => {
        let view = self.held.as_ref().expect("the typed view is held").to_classic().to_typed();
        self.remember(view);
      },
      | "dropView" => drop(self.held.take().expect("the typed view is held")),
      | "terminateView" => {
        let view = self.held.as_ref().expect("the typed view is held");
        if !self.requested {
          let callback_view = Arc::clone(view);
          view
            .to_classic()
            .register_on_termination(move || {
              let again = callback_view.to_classic().to_typed();
              assert!(Arc::ptr_eq(&callback_view, &again));
            })
            .expect("termination callbacks are still accepted");
        }
        let termination = view.terminate();
        view.to_classic().downgrade().run_until_idle();
        termination.result().expect("termination completes").expect("termination succeeds");
        self.requested = true;
      },
      | "dropClassic" => drop(self.owner.take().expect("the classic owner is alive")),
      | other => panic!("unknown action {other}"),
    }
  }

  fn remember(&mut self, view: Arc<TypedSystem>) {
    assert_eq!(self.uid, view.to_classic().uid());
    let instance = Arc::downgrade(&view);
    if !self.adapter.ptr_eq(&instance) {
      self.generations += 1;
      self.adapter = instance;
    }
    self.held = Some(view);
  }

  fn observation(&self) -> Observation {
    let owner = self.owner.is_some();
    let held = self.held.is_some();
    assert_eq!(self.adapter.upgrade().is_some(), self.generations > 0 && (owner || held));
    Observation {
      adapter: self.generations,
      owner,
      held,
      requested: self.requested,
      terminated: self.terminated.is_completed(),
    }
  }
}

fn replay(steps: &[Step]) -> Result<(), Mismatch> {
  let mut systems = BTreeMap::from([("a", LiveSystem::new()), ("b", LiveSystem::new())]);
  for (step, row) in steps.iter().enumerate() {
    if row.action != "init" {
      let (action, system) = row.action.split_once("(\"").expect("an action names a system");
      let system = system.strip_suffix("\")").expect("the action has a closing quote and parenthesis");
      systems.get_mut(system).expect("the system exists").act(action);
    }
    for (system, live) in &systems {
      let actual = live.observation();
      let expected = row.systems[*system];
      if actual != expected {
        return Err(Mismatch { step, action: row.action.clone(), system: (*system).into(), expected, actual });
      }
    }
    if let (Some(left), Some(right)) = (&systems["a"].held, &systems["b"].held) {
      assert!(!Arc::ptr_eq(left, right), "systems with the same name have distinct adapters");
    }
  }
  Ok(())
}

fn traces(json: &str) -> BTreeMap<String, Vec<Step>> {
  from_str(json).expect("Quint traces are valid JSON")
}

#[test]
fn classic_actor_system_to_typed_replays_quint_runs() {
  for (run, steps) in traces(include_str!("classic_actor_system_to_typed_traces.json")) {
    if let Err(mismatch) = replay(&steps) {
      panic!("{run}: {mismatch:?}");
    }
  }
}

#[test]
fn classic_actor_system_to_typed_rejects_recreating_the_adapter() {
  let runs = traces(include_str!("classic_actor_system_to_typed_recreates_adapter_traces.json"));
  let mismatch = replay(&runs["sameInstanceTest"]).expect_err("the second conversion reuses its adapter");
  assert_eq!((mismatch.step, mismatch.action.as_str(), mismatch.system.as_str()), (2, "adapt(\"a\")", "a"));
  assert_eq!((mismatch.expected.adapter, mismatch.actual.adapter), (2, 1));
  assert_eq!(Observation { adapter: 1, ..mismatch.expected }, mismatch.actual);
}

#[test]
fn classic_actor_system_to_typed_rejects_termination_on_adapter_drop() {
  let runs = traces(include_str!("classic_actor_system_to_typed_drop_terminates_traces.json"));
  let mismatch = replay(&runs["keepsCacheTest"]).expect_err("dropping the last view leaves the classic system running");
  assert_eq!((mismatch.step, mismatch.action.as_str(), mismatch.system.as_str()), (2, "dropView(\"a\")", "a"));
  assert!(mismatch.expected.terminated);
  assert_eq!(Observation { terminated: false, ..mismatch.expected }, mismatch.actual);
}

#[test]
fn concurrent_first_conversions_get_one_adapter() {
  let system = ClassicActorSystem::new("ConcurrentAdapter", Arc::new(ChannelBoundary::new()));
  let barrier = Barrier::new(2);
  let convert = || {
    barrier.wait();
    system.to_typed()
  };
  let (left, right) = thread::scope(|scope| {
    let first = scope.spawn(convert);
    (convert(), first.join().expect("concurrent conversion succeeds"))
  });
  assert!(Arc::ptr_eq(&left, &right));
}

#[test]
fn adapted_termination_runs_tasks_registered_on_the_classic_system() {
  let mut classic = ClassicActorSystem::new("AdapterShutdown", Arc::new(ChannelBoundary::new()));
  let coordinated = classic.register_extension(&CoordinatedShutdownId).expect("coordinated shutdown is registered");
  let runs = Arc::new(AtomicUsize::new(0));
  let task_runs = Arc::clone(&runs);
  coordinated
    .add_task("before-service-unbind", "record", move || {
      task_runs.fetch_add(1, Ordering::Relaxed);
      ready(Ok(()))
    })
    .expect("the phase accepts the task");

  let adapter = classic.to_typed();
  adapter.terminate();
  classic.terminate();
  classic.run_until_idle();

  assert!(classic.when_terminated().result().unwrap().is_ok());
  assert_eq!(runs.load(Ordering::Relaxed), 1);
}

struct ReenterOnDrop(Arc<TypedSystem>);

impl Extension for ReenterOnDrop {}

impl Drop for ReenterOnDrop {
  fn drop(&mut self) {
    let again = self.0.to_classic().to_typed();
    assert!(Arc::ptr_eq(&self.0, &again));
  }
}

struct ReenterOnDropId;

impl ExtensionId for ReenterOnDropId {
  type Ext = ReenterOnDrop;

  fn create_extension(&self, system: &mut ClassicActorSystem) -> Result<Self::Ext, ExtensionError> {
    Ok(ReenterOnDrop(system.to_typed()))
  }
}

#[test]
fn dropping_classic_releases_an_extension_that_owns_the_adapter() {
  let mut classic = ClassicActorSystem::new("ExtensionOwnsAdapter", Arc::new(ChannelBoundary::new()));
  let extension = classic.register_extension(&ReenterOnDropId).expect("the extension is registered");
  let adapter = Arc::downgrade(&extension.0);
  let weak_extension = Arc::downgrade(&extension);
  drop(extension);
  drop(classic);
  assert!(weak_extension.upgrade().is_none());
  assert!(adapter.upgrade().is_none());
}
