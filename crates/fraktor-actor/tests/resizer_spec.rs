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

use fraktor_actor_kernel::kernel::actor::deploy::{
  DefaultResizer, DeployedRouter, Deployer, DeploymentSection, ResizerSection, RouterSelection,
};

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

#[test]
fn return_none_if_neither_resizer_is_enabled_which_is_default() {
  assert_eq!(resizer_from_config(None), None);
}
