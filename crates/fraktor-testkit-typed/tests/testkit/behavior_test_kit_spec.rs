// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala.

use std::convert::Infallible;

use fraktor_actor_typed::behavior::{Behavior, Behaviors};
use fraktor_testkit_typed::behavior_test_kit::{BehaviorTestKit, Effect};

/// The original `Parent.Command` has no value here: each of its commands
/// needs a context operation the typed context lacks
/// (docs/design/issue-1274-behavior-test-kit-specs.md).
type Command = Infallible;

/// The original `Parent.init` without `Behaviors.withTimers` (#1335) and
/// without its commands.
fn parent_init() -> Behavior<Command> {
  Behaviors::receive(|_, command: Command| match command {})
}

// BehaviorTestKit must "allow expecting NoEffects by type".
#[test]
fn behavior_test_kit_must_allow_expecting_no_effects_by_type() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.expect_effect_matching(|effect| matches!(effect, Effect::NoEffects).then_some(()));
}

// BehaviorTestKit must "allow expecting NoEffects".
#[test]
fn behavior_test_kit_must_allow_expecting_no_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.expect_effect(&Effect::NoEffects);
}

// BehaviorTestKit must "allow assertions using partial functions - match on NoEffect".
#[test]
fn behavior_test_kit_must_allow_assertions_using_partial_functions_match_on_no_effect() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let has_effects = testkit.expect_effect_matching(|effect| match effect {
    | Effect::NoEffects => Some(false),
  });
  assert!(!has_effects);
}
