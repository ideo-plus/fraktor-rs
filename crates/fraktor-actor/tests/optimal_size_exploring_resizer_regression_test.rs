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

//! Regression tests for `DefaultOptimalSizeExploringResizer` and `OptimalResizerPolicy` (#1693).

use core::time::Duration;
use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    deploy::{DeployError, OptimalSizeExploringResizerSection},
    supervision::{ActorError, Directive, SupervisorStrategy},
    Actor, ActorContext, PoolKind, Props, RouterConfig,
  },
  message::Message,
  routing::{DefaultOptimalSizeExploringResizer, GetRoutees, Resizer, Routee, Routees},
};
use fraktor_actor_port::Clock;

struct FixedClock(AtomicU64);

impl Clock for FixedClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

struct DummyActor;

impl Actor for DummyActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn routees(system: &mut ActorSystem, count: usize) -> Vec<Routee> {
  let list: Vec<Routee> = (0..count).map(|_| Routee::ActorRef(system.actor_of(Props::new(|| DummyActor)))).collect();
  system.run_until_idle();
  list
}

fn pool_size(system: &mut ActorSystem, router: &ActorRef) -> usize {
  let ask = router.ask(GetRoutees);
  system.run_until_idle();
  let reply = ask.try_await_result(Duration::from_secs(1)).expect("router answers GetRoutees");
  reply.downcast_ref::<Routees>().expect("Routees reply").routees().len()
}

#[test]
fn explore_step_reaches_max_step() {
  let mut system = ActorSystem::new("ExploreMaxStep", Arc::new(ChannelBoundary::new()));
  let section = OptimalSizeExploringResizerSection {
    upper_bound: 30,
    explore_step_size: 0.3,
    chance_of_exploration: 1.0,
    ..OptimalSizeExploringResizerSection::default()
  };
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&section).unwrap();
  let mut log = BTreeMap::new();
  log.insert(10, Duration::from_millis(2));
  resizer.set_performance_log(log);

  let current = routees(&mut system, 10);
  let mut saw_max = false;
  for _ in 0..200 {
    let delta = resizer.resize(&current);
    assert!(delta.abs() >= 1 && delta.abs() <= 3, "delta out of 1..=3: {delta}");
    if delta.abs() == 3 {
      saw_max = true;
    }
  }
  assert!(saw_max, "1..=max_step sampling must be able to reach max_step=3");
}

#[test]
fn optimize_considers_symmetric_adjacent_sizes_excluding_current() {
  let mut system = ActorSystem::new("OptimizeSymmetric", Arc::new(ChannelBoundary::new()));
  let section = OptimalSizeExploringResizerSection {
    upper_bound: 30,
    chance_of_exploration: 0.0,
    optimization_range: 4,
    ..OptimalSizeExploringResizerSection::default()
  };
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&section).unwrap();
  let mut log = BTreeMap::new();
  log.insert(8, Duration::from_millis(5));
  log.insert(9, Duration::from_millis(4));
  log.insert(10, Duration::from_millis(3));
  log.insert(11, Duration::from_millis(4));
  log.insert(12, Duration::from_millis(1));
  log.insert(13, Duration::from_nanos(1));
  resizer.set_performance_log(log);

  let current = routees(&mut system, 10);
  // Two left neighbors (9, 8) and two right neighbors (11, 12); 12 is fastest -> +1.
  assert_eq!(resizer.resize(&current), 1);
}

#[test]
fn from_section_rejects_nan_parameters() {
  let nan_cases = [
    OptimalSizeExploringResizerSection {
      chance_of_ramping_down_when_full: f64::NAN,
      ..OptimalSizeExploringResizerSection::default()
    },
    OptimalSizeExploringResizerSection {
      chance_of_exploration: f64::NAN,
      ..OptimalSizeExploringResizerSection::default()
    },
    OptimalSizeExploringResizerSection {
      weight_of_latest_metric: f64::NAN,
      ..OptimalSizeExploringResizerSection::default()
    },
    OptimalSizeExploringResizerSection { explore_step_size: f64::NAN, ..OptimalSizeExploringResizerSection::default() },
    OptimalSizeExploringResizerSection { downsize_ratio: f64::NAN, ..OptimalSizeExploringResizerSection::default() },
  ];
  for section in &nan_cases {
    assert!(
      matches!(DefaultOptimalSizeExploringResizer::from_section(section), Err(DeployError::InvalidResizer { .. })),
      "NaN parameter must be rejected"
    );
  }
}

#[test]
fn optimize_movement_handles_i32_max_without_overflow() {
  let section = OptimalSizeExploringResizerSection {
    lower_bound: 0,
    upper_bound: i32::MAX as u32,
    chance_of_exploration: 0.0,
    ..OptimalSizeExploringResizerSection::default()
  };
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&section).unwrap();
  let mut log = BTreeMap::new();
  log.insert(i32::MAX, Duration::from_nanos(1));
  resizer.set_performance_log(log);
  assert_eq!(resizer.resize(&[]), 1_073_741_824);
}

#[test]
fn deferred_pool_retry_within_action_interval_still_runs_initial_resize() {
  let mut system = ActorSystem::new("RetryInitialResize", Arc::new(ChannelBoundary::new()));
  let parent = system.actor_of_named(Props::new(|| DummyActor), "supervisor").unwrap();
  system.run_until_idle();

  let clock = Arc::new(FixedClock(AtomicU64::new(10_000_000_000)));
  let section = OptimalSizeExploringResizerSection {
    lower_bound: 2,
    upper_bound: 6,
    action_interval: Duration::from_secs(60),
    ..OptimalSizeExploringResizerSection::default()
  };
  let resizer = DefaultOptimalSizeExploringResizer::from_section(&section)
    .unwrap()
    .with_clock(Arc::clone(&clock) as Arc<dyn Clock>);

  let attempts = Arc::new(AtomicUsize::new(0));
  let routee_props = Props::new({
    let attempts = Arc::clone(&attempts);
    move || {
      let attempt = attempts.fetch_add(1, Ordering::AcqRel);
      assert!(attempt > 0, "transient failure during first routee spawn");
      DummyActor
    }
  });
  let pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(resizer);
  let restart = SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Restart);
  let router =
    system.downgrade().try_spawn_child(&parent, routee_props.with_router(pool), Some("pool"), restart).unwrap();
  system.run_until_idle();

  assert!(!system.is_actor_terminated(&router));
  assert_eq!(pool_size(&mut system, &router), 2, "retry within action_interval must still create lower_bound routees");
}
