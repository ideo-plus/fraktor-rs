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
//! `actor-tests/src/test/scala/org/apache/pekko/routing/ResizerSpec.scala`.
//!
//! The original's `Resizer.fromConfig` reads the resizer of a deployment
//! section. The port reads it through the `Deployer`, which keeps the
//! resizer of a pool section in `DeployedRouter::Pool`; the sections are
//! round robin pools, as the original's `/router1` is.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    deploy::{
      DefaultResizer, DeployError, DeployedRouter, Deployer, DeploymentSection, ResizerSection, RouterSelection,
    },
    Actor, ActorContext, Props,
  },
  actor_system::ActorSystem,
  message::Message,
  routing::Routee,
};

struct TestActor;

impl Actor for TestActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

/// `DefaultResizer(lowerBound, upperBound, ...)` with the original's
/// defaults for every value not named.
fn resizer(lower_bound: u32, upper_bound: u32) -> DefaultResizer {
  DefaultResizer::new(lower_bound, upper_bound, 1, 0.2, 0.3, 0.1, 10).expect("the values are valid")
}

fn resizer_from_config(resizer: Option<ResizerSection>) -> Option<DefaultResizer> {
  let section = DeploymentSection { router: RouterSelection::RoundRobinPool, resizer, ..DeploymentSection::default() };
  let deployer = Deployer::from_sections([("/router".to_string(), section)]).expect("the section is valid");
  match deployer.lookup_path("/router").expect("the section is deployed").router.clone() {
    | DeployedRouter::Pool { resizer, .. } => resizer,
    | other => panic!("a pool section deploys a pool, not {other:?}"),
  }
}

// --- "Resizer fromConfig" ---
// The original's `resizer { enabled = on }` falls back to the reference
// values; the port's section is `ResizerSection::default()`, which holds
// them. The port also reads the bounds of the spec's `/router1`, so a
// deployer that answered the defaults for every section would fail.
#[test]
fn load_default_resizer_from_config_when_resizer_is_enabled() {
  assert_eq!(resizer_from_config(Some(ResizerSection::default())), Some(DefaultResizer::defaults()));

  let router1 = ResizerSection { lower_bound: 2, upper_bound: 3, ..ResizerSection::default() };
  let resizer = resizer_from_config(Some(router1)).expect("the resizer is enabled");
  assert_eq!((resizer.lower_bound(), resizer.upper_bound()), (2, 3));
}

// The original reads a `DefaultOptimalSizeExploringResizer`, which the port
// does not build yet.
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1693"]
fn load_metrics_based_resizer_from_config_when_optimal_size_exploring_resizer_is_enabled() {
  let section = DeploymentSection {
    router: RouterSelection::RoundRobinPool,
    optimal_size_exploring_resizer_enabled: true,
    ..DeploymentSection::default()
  };
  let deployer = Deployer::from_sections([("/router".to_string(), section)])
    .expect("an optimal-size-exploring resizer section is valid");
  match deployer.lookup_path("/router").expect("the section is deployed").router.clone() {
    | DeployedRouter::Pool { resizer, .. } => assert!(resizer.is_some(), "the resizer is enabled"),
    | other => panic!("a pool section deploys a pool, not {other:?}"),
  }
}

#[test]
fn throws_exception_when_both_resizer_and_optimal_size_exploring_resizer_is_enabled() {
  let section = DeploymentSection {
    router: RouterSelection::RoundRobinPool,
    resizer: Some(ResizerSection::default()),
    optimal_size_exploring_resizer_enabled: true,
    ..DeploymentSection::default()
  };
  let error = Deployer::from_sections([("/router".to_string(), section)]).expect_err("both resizers are refused");
  assert_eq!(
    error,
    DeployError::ResizerInitialization {
      reason: "cannot enable both resizer and optimal-size-exploring-resizer".to_string()
    }
  );
}

#[test]
fn return_none_if_neither_resizer_is_enabled_which_is_default() {
  assert_eq!(resizer_from_config(None), None);
}

// --- "DefaultResizer" ---
#[test]
fn use_settings_to_evaluate_capacity() {
  let resizer = resizer(2, 3);

  assert_eq!(resizer.capacity(&[]), 2);

  let mut system = ActorSystem::new("ResizerSpec", Arc::new(ChannelBoundary::new()));
  let current = [
    Routee::ActorRef(system.actor_of(Props::new(|| TestActor))),
    Routee::ActorRef(system.actor_of(Props::new(|| TestActor))),
  ];
  system.run_until_idle();
  assert_eq!(resizer.capacity(&current), 0);
}

#[test]
fn use_settings_to_evaluate_ramp_up() {
  // DefaultResizer(lowerBound = 2, upperBound = 10, rampupRate = 0.2)
  let resizer = resizer(2, 10);

  assert_eq!(resizer.rampup(9, 10), 0);
  assert_eq!(resizer.rampup(5, 5), 1);
  assert_eq!(resizer.rampup(6, 6), 2);
}

#[test]
fn use_settings_to_evaluate_backoff() {
  // DefaultResizer(lowerBound = 2, upperBound = 10, backoffThreshold = 0.3, backoffRate = 0.1)
  let resizer = resizer(2, 10);

  assert_eq!(resizer.backoff(10, 10), 0);
  assert_eq!(resizer.backoff(4, 10), 0);
  assert_eq!(resizer.backoff(3, 10), 0);
  assert_eq!(resizer.backoff(2, 10), -1);
  assert_eq!(resizer.backoff(0, 10), -1);
  assert_eq!(resizer.backoff(1, 9), -1);
  assert_eq!(resizer.backoff(0, 9), -1);
}
