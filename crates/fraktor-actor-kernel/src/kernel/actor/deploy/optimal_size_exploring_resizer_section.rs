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

//! The `optimal-size-exploring-resizer` section of a deployment configuration.

use core::time::Duration;

/// The `optimal-size-exploring-resizer` part of a [`DeploymentSection`](super::DeploymentSection).
///
/// Mirrors `pekko.actor.deployment.default.optimal-size-exploring-resizer` in
/// Pekko v2.0.0 `reference.conf`. The presence of `Some(section)` in
/// [`DeploymentSection::optimal_size_exploring_resizer`](super::DeploymentSection::optimal_size_exploring_resizer)
/// represents `enabled = on`.
#[derive(Clone, PartialEq, Debug)]
pub struct OptimalSizeExploringResizerSection {
  /// The `lower-bound`; default is 1.
  pub lower_bound: u32,
  /// The `upper-bound`; default is 10 in `reference.conf`.
  pub upper_bound: u32,
  /// The `chance-of-ramping-down-when-full`; default is 0.2.
  pub chance_of_ramping_down_when_full: f64,
  /// The `action-interval`; default is 5 seconds.
  pub action_interval: Duration,
  /// The `downsize-after-underutilized-for`; default is 72 hours.
  pub downsize_after_underutilized_for: Duration,
  /// The `optimization-range`; default is 16.
  pub optimization_range: u32,
  /// The `explore-step-size`; default is 0.1.
  pub explore_step_size: f64,
  /// The `chance-of-exploration`; default is 0.4.
  pub chance_of_exploration: f64,
  /// The `downsize-ratio`; default is 0.8.
  pub downsize_ratio: f64,
  /// The `weight-of-latest-metric`; default is 0.5.
  pub weight_of_latest_metric: f64,
}

impl Default for OptimalSizeExploringResizerSection {
  /// The values of `reference.conf`'s
  /// `pekko.actor.deployment.default.optimal-size-exploring-resizer`.
  fn default() -> Self {
    Self {
      lower_bound: 1,
      upper_bound: 10,
      chance_of_ramping_down_when_full: 0.2,
      action_interval: Duration::from_secs(5),
      downsize_after_underutilized_for: Duration::from_secs(72 * 3600),
      optimization_range: 16,
      explore_step_size: 0.1,
      chance_of_exploration: 0.4,
      downsize_ratio: 0.8,
      weight_of_latest_metric: 0.5,
    }
  }
}
