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

//! Helpers shared by the tests of the crate.

use quint_connect::{Driver, Result, Step};
use serde::de::DeserializeOwned;

mod mbt_support_test;

pub(crate) use mbt_support_test::{assert_rejected_as_named, run_mbt, Mutant};

/// Reads the nondeterministic pick `name` of `step`.
use std::io;
pub(crate) fn pick<T: DeserializeOwned>(step: &Step, name: &str) -> Result<T> {
  let value = step.nondet_picks.get(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

/// The source change and the first mismatch expected from replaying its traces.
pub(crate) struct MbtMutant<S> {
  pub(crate) name: &'static str,
  pub(crate) from: &'static str,
  pub(crate) to: &'static str,
  pub(crate) at: &'static str,
  pub(crate) differs: fn(&S, &S) -> bool,
}

/// Checks that each mutant differs from the implementation as specified.
pub(crate) fn assert_rejects_mutants<D: Driver + Default>(
  spec: &str,
  seed: &str,
  samples: usize,
  steps: usize,
  mutants: &[MbtMutant<D::State>],
) {
  for &MbtMutant { name, from, to, at, differs } in mutants {
    let mutant = mbt_support_test::Mutant::new(name, spec, from, to);
    mbt_support_test::assert_rejected(name, Some(at), D::default(), differs, |driver| {
      mbt_support_test::run_mbt(name, mutant.spec(), seed, samples, steps, driver)
    });
  }
}
