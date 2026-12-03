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

//! Shared helpers for `quint-connect` model-based tests.
//!
//! Runtime `QUINT_SEED` environment-variable switching is supported only when
//! tests invoke [`run_mbt`]. The `#[quint_run]` attribute macro from
//! `quint-connect 0.1.2` reads `option_env!("QUINT_SEED")` at compile time and
//! does not observe runtime environment variables.
//!
//! `QUINT_SEED` resolution in [`run_mbt`]:
//! - unset or empty: uses the test's pinned `default_seed` for reproducible CI runs;
//! - `"random"`: draws a fresh random hex seed via `std::collections::hash_map::RandomState`;
//! - any other value: passes that seed directly to `quint run`.

use core::hash::BuildHasher;

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

fn fresh_random_seed() -> String {
  let seed = (std::collections::hash_map::RandomState::new().hash_one(0_u64) & 0xffff_ffff) as u32;
  format!("0x{seed:x}")
}

fn resolve_seed(default_seed: &str) -> String {
  match std::env::var("QUINT_SEED") {
    | Ok(value) if value.eq_ignore_ascii_case("random") => fresh_random_seed(),
    | Ok(value) if !value.is_empty() => value,
    | _ => default_seed.to_string(),
  }
}

pub(crate) fn run_mbt<D: Driver>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  default_seed: &str,
  max_samples: usize,
  max_steps: usize,
  driver: D,
) {
  let config = Config {
    test_name: test_name.to_string(),
    gen_config: RunConfig {
      spec: spec.to_string(),
      main: main.map(str::to_string),
      init: None,
      step: None,
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: resolve_seed(default_seed),
    },
  };
  if let Err(err) = run_test(driver, config) {
    panic!("{err}");
  }
}

/// Runs `driver` against the traces of `spec` that take `step` instead of the
/// spec's own `step` action, for a spec that keeps a narrower step for the
/// model-based test of one behavior.
pub(crate) fn run_mbt_with_step<D: Driver>(
  test_name: &str,
  spec: &str,
  step: &str,
  default_seed: &str,
  max_samples: usize,
  max_steps: usize,
  driver: D,
) {
  let config = Config {
    test_name: test_name.to_string(),
    gen_config: RunConfig {
      spec: spec.to_string(),
      main: None,
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: resolve_seed(default_seed),
    },
  };
  if let Err(err) = run_test(driver, config) {
    panic!("{err}");
  }
}

pub(crate) fn pick_i64(step: &Step, name: &str) -> Result<i64> {
  let pick =
    step.nondet_picks.get(name).ok_or_else(|| std::io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(i64::deserialize(pick.clone())?)
}

pub(crate) fn pick_bool(step: &Step, name: &str) -> Result<bool> {
  let pick =
    step.nondet_picks.get(name).ok_or_else(|| std::io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(bool::deserialize(pick.clone())?)
}

pub(crate) fn pick_enum<T: DeserializeOwned>(step: &Step, name: &str) -> Result<T> {
  pick_value(step, name)
}

pub(crate) fn pick_value<T: DeserializeOwned>(step: &Step, name: &str) -> Result<T> {
  let pick =
    step.nondet_picks.get(name).ok_or_else(|| std::io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(pick.clone())?)
}
