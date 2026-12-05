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

// Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor-tests/src/test/scala/org/apache/pekko/actor/CoordinatedShutdownSpec.scala.

use std::{
  collections::{BTreeMap, BTreeSet},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor_system::coordinated_shutdown::{
  ClusterDowningReason, CoordinatedShutdownConfig, CoordinatedShutdownSettings, CoordinatedShutdownSettingsError,
  ShutdownPhaseConfig,
};

fn phase(depends_on: &[&str]) -> ShutdownPhaseConfig {
  ShutdownPhaseConfig {
    depends_on: depends_on.iter().copied().map(str::to_owned).collect(),
    timeout: Some(Duration::from_secs(10)),
    recover: Some(true),
    enabled: Some(true),
  }
}

// Scala's `Map` keeps the last entry of a repeated key, and so does
// `BTreeMap::insert`.
fn phases_config(definitions: &[(&str, &[&str])]) -> CoordinatedShutdownConfig {
  let mut phases = BTreeMap::new();
  for &(name, depends_on) in definitions {
    phases.insert(name.to_owned(), phase(depends_on));
  }
  CoordinatedShutdownConfig { phases, ..CoordinatedShutdownConfig::default() }
}

fn default_settings() -> CoordinatedShutdownSettings {
  CoordinatedShutdownSettings::try_from(CoordinatedShutdownConfig::default()).expect("the default settings are valid")
}

fn check_topological_sort(definitions: &[(&str, &[&str])]) -> Vec<String> {
  let config = phases_config(definitions);
  let settings = CoordinatedShutdownSettings::try_from(config.clone()).expect("an acyclic phase graph");
  let result = settings.ordered_phases().to_vec();
  for (index, name) in result.iter().enumerate() {
    if let Some(phase) = config.phases.get(name) {
      for dependency in &phase.depends_on {
        let position = result.iter().position(|ordered| ordered == dependency);
        assert!(
          position.is_some_and(|position| position < index),
          "phase [{name}] depends on [{dependency}] but was ordered before it in topological sort result {result:?}"
        );
      }
    }
  }
  result
}

// CoordinatedShutdown must "sort phases in topological order".
#[test]
fn coordinated_shutdown_must_sort_phases_in_topological_order() {
  assert!(check_topological_sort(&[]).is_empty());

  assert_eq!(check_topological_sort(&[("a", &[])]), ["a"]);

  assert_eq!(check_topological_sort(&[("b", &["a"])]), ["a", "b"]);

  let result1 = check_topological_sort(&[("c", &["a"]), ("b", &["a"])]);
  assert_eq!(result1[0], "a");
  // b, c can be in any order
  assert_eq!(result1.iter().map(String::as_str).collect::<BTreeSet<_>>(), BTreeSet::from(["a", "b", "c"]));

  assert_eq!(check_topological_sort(&[("b", &["a"]), ("c", &["b"])]), ["a", "b", "c"]);

  assert_eq!(check_topological_sort(&[("b", &["a"]), ("c", &["a", "b"])]), ["a", "b", "c"]);

  let result2 = check_topological_sort(&[("c", &["a", "b"])]);
  assert_eq!(result2.last().map(String::as_str), Some("c"));
  // a, b can be in any order
  assert_eq!(result2.iter().map(String::as_str).collect::<BTreeSet<_>>(), BTreeSet::from(["a", "b", "c"]));

  assert_eq!(
    check_topological_sort(&[("b", &["a"]), ("c", &["b"]), ("d", &["b", "c"]), ("e", &["d"])]),
    ["a", "b", "c", "d", "e"]
  );

  let result3 = check_topological_sort(&[("a2", &["a1"]), ("a3", &["a2"]), ("b2", &["b1"]), ("b3", &["b2"])]);
  let (a, b): (Vec<_>, Vec<_>) = result3.iter().map(String::as_str).partition(|name| name.starts_with('a'));
  assert_eq!(a, ["a1", "a2", "a3"]);
  assert_eq!(b, ["b1", "b2", "b3"]);
}

// CoordinatedShutdown must "detect cycles in phases (non-DAG)".
#[test]
fn coordinated_shutdown_must_detect_cycles_in_phases() {
  let cyclic: [&[(&str, &[&str])]; 4] = [
    &[("a", &["a"])],
    &[("b", &["a"]), ("a", &["b"])],
    &[("c", &["a"]), ("c", &["b"]), ("b", &["c"])],
    &[("d", &["a"]), ("d", &["c"]), ("c", &["b"]), ("b", &["d"])],
  ];

  for definitions in cyclic {
    let result = CoordinatedShutdownSettings::try_from(phases_config(definitions));
    assert!(
      matches!(result, Err(CoordinatedShutdownSettingsError::PhaseCycle { .. })),
      "a phase graph with a cycle was not rejected as a cycle: {definitions:?} gave {result:?}"
    );
  }
}

// CoordinatedShutdown must "have pre-defined phases from config".
#[test]
fn coordinated_shutdown_must_have_pre_defined_phases_from_config() {
  assert_eq!(
    default_settings().ordered_phases(),
    [
      "before-service-unbind",
      "service-unbind",
      "service-requests-done",
      "service-stop",
      "before-cluster-shutdown",
      "cluster-sharding-shutdown-region",
      "cluster-leave",
      "cluster-exiting",
      "cluster-exiting-done",
      "cluster-shutdown",
      "before-actor-system-terminate",
      "actor-system-terminate",
    ]
  );
}

// CoordinatedShutdown must "parse phases from config".
#[test]
fn coordinated_shutdown_must_parse_phases_from_config() {
  let config = CoordinatedShutdownConfig {
    default_phase_timeout: Duration::from_secs(10),
    phases: BTreeMap::from([
      ("a".to_owned(), ShutdownPhaseConfig::default()),
      (
        "b".to_owned(),
        ShutdownPhaseConfig {
          depends_on: BTreeSet::from(["a".to_owned()]),
          timeout: Some(Duration::from_secs(15)),
          ..ShutdownPhaseConfig::default()
        },
      ),
      (
        "c".to_owned(),
        ShutdownPhaseConfig {
          depends_on: BTreeSet::from(["a".to_owned(), "b".to_owned()]),
          recover: Some(false),
          ..ShutdownPhaseConfig::default()
        },
      ),
    ]),
    ..CoordinatedShutdownConfig::default()
  };

  let settings = CoordinatedShutdownSettings::try_from(config).expect("the phases a, b and c are valid");

  let parsed: BTreeMap<&str, (BTreeSet<&str>, Duration, bool, bool)> = settings
    .phases()
    .iter()
    .map(|(name, phase)| {
      let depends_on = phase.depends_on().iter().map(String::as_str).collect();
      (name.as_str(), (depends_on, phase.timeout(), phase.recover(), phase.enabled()))
    })
    .collect();
  assert_eq!(
    parsed,
    BTreeMap::from([
      ("a", (BTreeSet::new(), Duration::from_secs(10), true, true)),
      ("b", (BTreeSet::from(["a"]), Duration::from_secs(15), true, true)),
      ("c", (BTreeSet::from(["a", "b"]), Duration::from_secs(10), false, true)),
    ])
  );
}

// CoordinatedShutdown must "default exit code to 0".
#[test]
fn coordinated_shutdown_must_default_exit_code_to_0() {
  assert_eq!(default_settings().exit_code(None), 0);
}

// CoordinatedShutdown must "default exit code to -1 when the Reason is
// ClusterDowning".
#[test]
fn coordinated_shutdown_must_default_exit_code_to_minus_1_when_the_reason_is_cluster_downing() {
  assert_eq!(default_settings().exit_code(Some(&ClusterDowningReason)), -1);
}

// CoordinatedShutdown must "not allow terminate-actor-system=off &&
// run-by-actor-system-terminate=on".
#[test]
fn coordinated_shutdown_must_not_allow_terminate_actor_system_off_and_run_by_actor_system_terminate_on() {
  let config = CoordinatedShutdownConfig { terminate_actor_system: false, ..CoordinatedShutdownConfig::default() };

  let result = CoordinatedShutdownSettings::try_from(config);

  assert!(
    matches!(result, Err(CoordinatedShutdownSettingsError::Configuration(_))),
    "terminate-actor-system=off with run-by-actor-system-terminate=on was not rejected as a configuration: {result:?}"
  );
}
