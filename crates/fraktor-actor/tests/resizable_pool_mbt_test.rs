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

//! Replays the named runs of `specs/resizable_pool.qnt` on a round robin pool
//! of no routees whose resizer is the spec's (#1357). A run that starts with
//! `initFromSection` replays on a pool that `FromConfig` takes from a round
//! robin deployment section with a `DefaultResizer` of the spec's bounds
//! (#1771). A run that starts with `initRefusedAtStart` replays on a pool
//! whose routees a deployment section refuses, one that starts with
//! `initThrowingResizer` on a pool whose resizer throws, and a run with
//! `sendWhileHeadFull` on a pool whose head mailbox holds one message.

use core::time::Duration;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    deploy::{Deployer, DeploymentSection, ResizerSection, RouterSelection},
    dispatch_settings::{DispatchSettings, MailboxDefinition},
    Actor, ActorContext, FromConfig, PoolKind, Props, RouterConfig, Terminated,
  },
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  message::Message,
  routing::{AdjustPoolSize, GetRoutees, Resizer, Routee, Routees},
  setup::ActorSystemSetup,
};
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Pool {
  routees: usize,
  head_alive: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  pool: Pool,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  resize_every_other_message_test: Vec<Step>,
  coalesced_resizes_test: Vec<Step>,
  clamp_adjust_pool_size_test: Vec<Step>,
  not_terminate_when_empty_test: Vec<Step>,
  all_actions_reachable_test: Vec<Step>,
  section_pool_starts_at_lower_bound_test: Vec<Step>,
  refused_resize_leaves_the_flag_test: Vec<Step>,
  refused_initial_resize_test: Vec<Step>,
  resizer_throwing_at_start_test: Vec<Step>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Pool,
  actual: Pool,
}

/// The spec's resizer: every second message; up to the lower bound 2 when
/// below it, one more below the upper bound 4, nothing at it.
struct StepResizer;

impl Resizer for StepResizer {
  fn is_time_for_resize(&self, message_counter: u64) -> bool {
    message_counter.is_multiple_of(2)
  }

  fn resize(&self, current_routees: &[Routee]) -> i32 {
    let routees = i32::try_from(current_routees.len()).unwrap();
    if routees < 2 {
      2 - routees
    } else if routees < 4 {
      1
    } else {
      0
    }
  }

  fn clamp(&self, proposed_size: i32) -> i32 {
    proposed_size.clamp(2, 4)
  }
}

/// A resizer that throws when it resizes, so the pool's initial resize throws.
struct ThrowingResizer;

impl Resizer for ThrowingResizer {
  fn is_time_for_resize(&self, _message_counter: u64) -> bool {
    true
  }

  fn resize(&self, _current_routees: &[Routee]) -> i32 {
    panic!("the resizer cannot resize")
  }
}

struct TestActor;

impl Actor for TestActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

struct Watcher {
  target: ActorRef,
  terminated: Arc<Mutex<bool>>,
}

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    context.watch(&self.target);
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<Terminated>().is_some() {
      *self.terminated.lock().unwrap() = true;
    }
  }
}

fn routees(system: &mut ActorSystem, router: &ActorRef) -> Vec<ActorRef> {
  let reply = router.ask(GetRoutees);
  system.run_until_idle();
  let Ok(reply) = reply.try_await_result(Duration::from_secs(1)) else {
    return Vec::new();
  };
  let routees = reply.downcast_ref::<Routees>().expect("the reply is Routees").routees();
  routees
    .iter()
    .map(|routee| match routee {
      | Routee::ActorRef(actor_ref) => actor_ref.clone(),
      | other => panic!("a pool routes to its children: {other:?}"),
    })
    .collect()
}

// The model's section pool: `FromConfig` resolved by a round robin section with
// a `DefaultResizer` of the model's bounds and no `nr-of-instances`
// (`ResizerSpec.scala:144-158`). Its first resize after the initial one is due
// at the model's second message.
fn section_pool() -> (ActorSystem, ActorRef) {
  let section = DeploymentSection {
    router: RouterSelection::RoundRobinPool,
    resizer: Some(ResizerSection {
      lower_bound: 2,
      upper_bound: 4,
      messages_per_resize: 2,
      ..ResizerSection::default()
    }),
    ..DeploymentSection::default()
  };
  let deployer = Deployer::from_sections([("/router".to_string(), section)]).expect("the section is valid");
  let mut system = ActorSystem::with_setup(
    "ResizablePool",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(deployer),
  );
  let router =
    system.actor_of_named(Props::new(|| TestActor).with_from_config(FromConfig::default()), "router").unwrap();
  (system, router)
}

// The model's pool whose initial resize is refused: a deployment section
// names a missing dispatcher for every routee of `/router`.
fn refusing_pool() -> (ActorSystem, ActorRef) {
  let section = DeploymentSection { dispatcher: "missing".to_string(), ..DeploymentSection::default() };
  let deployer = Deployer::from_sections([("/router/*".to_string(), section)]).expect("the section is valid");
  let mut system = ActorSystem::with_setup(
    "ResizablePool",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(deployer),
  );
  let pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(StepResizer);
  let router = system.actor_of_named(Props::new(|| TestActor).with_router(pool), "router").unwrap();
  (system, router)
}

// The model's pool whose head mailbox one management message fills: the
// pool's mailbox is bounded to one message and refuses at once.
fn bounded_pool() -> (ActorSystem, ActorRef) {
  let mut settings = DispatchSettings::new();
  settings.define_mailbox("bounded-head", MailboxDefinition::bounded(1, 0));
  let mut system = ActorSystem::with_setup(
    "ResizablePool",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
  );
  let pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(StepResizer);
  let router = system.actor_of(Props::new(|| TestActor).with_mailbox("bounded-head").with_router(pool));
  (system, router)
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let (mut system, router) = if steps.first().is_some_and(|step| step.action == "initFromSection") {
    section_pool()
  } else if steps.first().is_some_and(|step| step.action == "initRefusedAtStart") {
    refusing_pool()
  } else if steps.first().is_some_and(|step| step.action == "initThrowingResizer") {
    let mut system = ActorSystem::new("ResizablePool", Arc::new(ChannelBoundary::new()));
    let pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(ThrowingResizer);
    let router = system.actor_of_named(Props::new(|| TestActor).with_router(pool), "router").unwrap();
    (system, router)
  } else if steps.iter().any(|step| step.action == "sendWhileHeadFull") {
    bounded_pool()
  } else {
    let mut system = ActorSystem::new("ResizablePool", Arc::new(ChannelBoundary::new()));
    let pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(StepResizer);
    let router = system.actor_of(Props::new(|| TestActor).with_router(pool));
    (system, router)
  };
  let terminated = Arc::new(Mutex::new(false));
  let _watcher = system.actor_of(Props::new({
    let target = router.clone();
    let terminated = Arc::clone(&terminated);
    move || Watcher { target: target.clone(), terminated: Arc::clone(&terminated) }
  }));
  system.run_until_idle();

  for step in steps {
    let dead_letters = system.dead_letters();
    let observed = match step.action.as_str() {
      | "init" | "initFromSection" | "initRefusedAtStart" | "initThrowingResizer" => true,
      | "send" => {
        router.tell(1_u32, dead_letters);
        false
      },
      | "sendWhileHeadFull" => {
        router.tell(GetRoutees, dead_letters.clone());
        router.tell(1_u32, dead_letters);
        false
      },
      | "sendManagement" => {
        router.tell(GetRoutees, dead_letters);
        false
      },
      | "drain" => true,
      | "adjustUp" => {
        router.tell(AdjustPoolSize::new(3), dead_letters);
        true
      },
      | "adjustDown" => {
        router.tell(AdjustPoolSize::new(-3), dead_letters);
        true
      },
      | "stopAll" => {
        for routee in routees(&mut system, &router) {
          system.stop(&routee);
        }
        true
      },
      | action => panic!("unrecognized pool action {action}"),
    };
    if !observed {
      continue;
    }
    system.run_until_idle();
    let head_alive = !*terminated.lock().unwrap() && !system.is_actor_terminated(&router);
    let routees = if head_alive { routees(&mut system, &router).len() } else { 0 };
    let actual = Pool { routees, head_alive };
    let model = Pool { routees: step.pool.routees, head_alive: step.pool.head_alive };
    if actual != model {
      return Err(Difference { action: step.action.clone(), model, actual });
    }
  }
  Ok(())
}

fn traces(fixture: &str) -> Traces {
  itf::from_str(fixture).unwrap()
}

#[test]
fn resizable_pool_replays_the_runs() {
  let traces = traces(include_str!("resizable_pool_traces.json"));
  for run in [
    &traces.resize_every_other_message_test,
    &traces.coalesced_resizes_test,
    &traces.clamp_adjust_pool_size_test,
    &traces.not_terminate_when_empty_test,
    &traces.all_actions_reachable_test,
    &traces.section_pool_starts_at_lower_bound_test,
    &traces.refused_resize_leaves_the_flag_test,
    &traces.refused_initial_resize_test,
    &traces.resizer_throwing_at_start_test,
  ] {
    assert!(!run.is_empty());
    replay(run).unwrap();
  }
}

#[test]
fn resizable_pool_rejects_a_management_message_that_takes_a_counter() {
  let traces = traces(include_str!("resizable_pool_management_counts_traces.json"));
  let difference = replay(&traces.resize_every_other_message_test).unwrap_err();
  assert_eq!(difference.action, "drain");
  assert_eq!((difference.model.routees, difference.actual.routees), (4, 3));
}

#[test]
fn resizable_pool_rejects_a_flag_left_set() {
  let traces = traces(include_str!("resizable_pool_flag_never_cleared_traces.json"));
  let difference = replay(&traces.coalesced_resizes_test).unwrap_err();
  assert_eq!(difference.action, "drain");
  assert_eq!((difference.model.routees, difference.actual.routees), (3, 4));
}

#[test]
fn resizable_pool_rejects_an_unclamped_adjust_pool_size() {
  let traces = traces(include_str!("resizable_pool_no_clamp_traces.json"));
  let difference = replay(&traces.clamp_adjust_pool_size_test).unwrap_err();
  assert_eq!(difference.action, "adjustUp");
  assert_eq!((difference.model.routees, difference.actual.routees), (5, 4));
}

#[test]
fn resizable_pool_rejects_a_head_that_stops_when_empty() {
  let traces = traces(include_str!("resizable_pool_stops_when_empty_traces.json"));
  let difference = replay(&traces.not_terminate_when_empty_test).unwrap_err();
  assert_eq!(difference.action, "stopAll");
  assert_eq!((difference.model.head_alive, difference.actual.head_alive), (false, true));
}

#[test]
fn resizable_pool_rejects_a_pool_without_the_initial_resize() {
  let traces = traces(include_str!("resizable_pool_no_initial_resize_traces.json"));
  let difference = replay(&traces.resize_every_other_message_test).unwrap_err();
  assert_eq!(difference.action, "init");
  assert_eq!((difference.model.routees, difference.actual.routees), (0, 2));
}

#[test]
fn resizable_pool_rejects_a_section_pool_that_drops_the_resizer() {
  let traces = traces(include_str!("resizable_pool_section_resizer_dropped_traces.json"));
  let difference = replay(&traces.section_pool_starts_at_lower_bound_test).unwrap_err();
  assert_eq!(difference.action, "initFromSection");
  assert_eq!((difference.model.routees, difference.actual.routees), (1, 2));
}

#[test]
fn resizable_pool_rejects_a_refused_resize_that_clears_the_flag() {
  let traces = traces(include_str!("resizable_pool_clears_refused_flag_traces.json"));
  let difference = replay(&traces.refused_resize_leaves_the_flag_test).unwrap_err();
  assert_eq!(difference.action, "drain");
  assert_eq!((difference.model.routees, difference.actual.routees), (3, 2));
}

#[test]
fn resizable_pool_rejects_a_pool_kept_after_its_initial_resize_is_refused() {
  let traces = traces(include_str!("resizable_pool_keeps_refused_pool_traces.json"));
  let difference = replay(&traces.refused_initial_resize_test).unwrap_err();
  assert_eq!(difference.action, "initRefusedAtStart");
  assert_eq!((difference.model.head_alive, difference.actual.head_alive), (true, false));
  let difference = replay(&traces.resizer_throwing_at_start_test).unwrap_err();
  assert_eq!(difference.action, "initThrowingResizer");
  assert_eq!((difference.model.head_alive, difference.actual.head_alive), (true, false));
}
