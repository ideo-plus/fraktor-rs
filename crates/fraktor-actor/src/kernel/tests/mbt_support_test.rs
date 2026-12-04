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

use alloc::{
  borrow::ToOwned,
  format,
  string::{String, ToString},
};
use core::{
  hash::BuildHasher,
  sync::atomic::{AtomicUsize, Ordering},
};
use std::path::PathBuf;

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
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
  if let Err(err) = replay_mbt(test_name, spec, main, &resolve_seed(default_seed), max_samples, max_steps, driver) {
    panic!("{err}");
  }
}

/// Replays traces of `spec` from `seed` and answers the outcome, so that a
/// negative control can expect the replay to fail.
pub(crate) fn replay_mbt<D: Driver>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  seed: &str,
  max_samples: usize,
  max_steps: usize,
  driver: D,
) -> Result {
  let config = Config {
    test_name: test_name.to_string(),
    gen_config: RunConfig {
      spec: spec.to_string(),
      main: main.map(str::to_string),
      init: None,
      step: None,
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: seed.to_string(),
    },
  };
  run_test(driver, config)
}

/// A parameterised model of `docs/design/specs` run on its own: a copy of
/// `<model>.qnt`, with `from` replaced by `to` when a mutation is given, next
/// to a module `main` that imports it with `params`. Both live in a temporary
/// directory that is removed on drop. quint resolves an import relative to the
/// importing file, so the model is copied next to the module.
pub(crate) struct ModelEntry {
  dir: PathBuf,
  spec: String,
}

impl ModelEntry {
  pub(crate) fn new(model: &str, main: &str, params: &str, mutation: Option<(&str, &str)>) -> Self {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let source = std::fs::read_to_string(format!("../../docs/design/specs/{model}.qnt")).expect("read the model");
    let text = match mutation {
      | Some((from, to)) => {
        assert_eq!(source.matches(from).count(), 1, "the mutation names one place in {model}.qnt");
        source.replace(from, to)
      },
      | None => source,
    };
    let dir = std::env::temp_dir().join(format!(
      "fraktor-actor-mbt-{}-{model}-{}",
      std::process::id(),
      NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("create the model directory");
    std::fs::write(dir.join(format!("{model}.qnt")), text).expect("copy the model");
    let entry = dir.join("entry.qnt");
    std::fs::write(&entry, format!("module {main} {{\n  import {model}({params}).* from \"./{model}\"\n}}\n"))
      .expect("write the entry module");
    let spec = entry.to_str().expect("a UTF-8 temporary path").to_string();
    Self { dir, spec }
  }

  pub(crate) fn spec(&self) -> &str {
    &self.spec
  }
}

impl Drop for ModelEntry {
  fn drop(&mut self) {
    let _ = std::fs::remove_dir_all(&self.dir);
  }
}

/// Asserts that `driver` rejects the traces of each mutant of `spec`: a copy
/// of the spec (a path under the crate, as `run_mbt` takes it) with `from`
/// replaced by `to`, in a temporary directory of its own. Each mutant is
/// replayed with the same seed and bounds as the spec's own model-based test,
/// and the replay must stop at a state where the model and the implementation
/// differ (#739).
pub(crate) fn assert_rejects_mutants<D: Driver>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  (seed, max_samples, max_steps): (&str, usize, usize),
  mutants: &[(&str, &str, &str)],
  driver: impl Fn() -> D,
) {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let source = std::fs::read_to_string(spec).expect("read the spec");
  let file = std::path::Path::new(spec).file_name().expect("a spec file").to_owned();
  for &(variant, from, to) in mutants {
    assert_eq!(source.matches(from).count(), 1, "the {variant} mutation names one place in {spec}");
    let dir = std::env::temp_dir().join(format!(
      "fraktor-actor-mutant-{}-{variant}-{}",
      std::process::id(),
      NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("create the mutant directory");
    let mutant = dir.join(&file);
    std::fs::write(&mutant, source.replacen(from, to, 1)).expect("write the mutant");
    let result = replay_mbt(
      &format!("{test_name} {variant}"),
      mutant.to_str().expect("a UTF-8 temporary path"),
      main,
      seed,
      max_samples,
      max_steps,
      driver(),
    );
    let _ = std::fs::remove_dir_all(&dir);
    let error = result.expect_err("the implementation rejects the mutant's traces");
    assert_eq!(error.to_string(), "State invariant failed", "{test_name} {variant}");
  }
}

/// `source` without the `.expect(...)` of its runs. A mutant breaks what the
/// runs expect, and `quint test` writes no trace for a run that fails.
pub(crate) fn without_expects(source: &str) -> String {
  let mut kept = String::new();
  let mut rest = source;
  while let Some(at) = rest.find(".expect(") {
    kept.push_str(&rest[..at]);
    let mut depth = 0_usize;
    let mut end = rest.len();
    for (offset, ch) in rest[at..].char_indices() {
      match ch {
        | '(' => depth += 1,
        | ')' => {
          depth -= 1;
          if depth == 0 {
            end = at + offset + 1;
            break;
          }
        },
        | _ => {},
      }
    }
    rest = &rest[end..];
  }
  kept.push_str(rest);
  kept
}

/// Asserts that `driver` rejects one named run of each mutant of `spec`, the
/// way [`assert_rejects_mutants`] does for random traces: each mutant is a
/// copy of the spec with `from` replaced by `to` and without the `.expect(...)`
/// of its runs, and its run `test` is replayed with `seed` (#739).
pub(crate) fn assert_rejects_run_mutants<D: Driver>(
  spec: &str,
  seed: &str,
  mutants: &[(&str, &str, &str, &str)],
  driver: impl Fn() -> D,
) {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let source = std::fs::read_to_string(spec).expect("read the spec");
  let file = std::path::Path::new(spec).file_name().expect("a spec file").to_owned();
  for &(variant, from, to, test) in mutants {
    assert_eq!(source.matches(from).count(), 1, "the {variant} mutation names one place in {spec}");
    let dir = std::env::temp_dir().join(format!(
      "fraktor-actor-run-mutant-{}-{variant}-{}",
      std::process::id(),
      NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("create the mutant directory");
    let mutant = dir.join(&file);
    std::fs::write(&mutant, without_expects(&source.replacen(from, to, 1))).expect("write the mutant");
    let config = Config {
      test_name: format!("{test} {variant}"),
      gen_config: TestConfig {
        spec: mutant.to_str().expect("a UTF-8 temporary path").to_string(),
        main: None,
        test: test.to_string(),
        max_samples: Some(1),
        seed: seed.to_string(),
      },
    };
    let result = run_test(driver(), config);
    let _ = std::fs::remove_dir_all(&dir);
    let error = result.expect_err("the implementation rejects the mutant's run");
    assert_eq!(error.to_string(), "State invariant failed", "{test} {variant}");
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
