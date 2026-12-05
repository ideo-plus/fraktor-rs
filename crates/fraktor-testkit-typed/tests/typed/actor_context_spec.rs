// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ActorContextSpec.scala.
//
// The other cases spawn actors in a running system and probe them, which the
// typed crates cannot do yet (docs/design/issue-1273-behavior-actor-context-specs.md).

use fraktor_actor_typed::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};

// An ActorContext must "be usable from Behavior.interpretMessage".
#[test]
fn an_actor_context_must_be_usable_from_behavior_interpret_message() {
  // The original only compiles this behavior and never runs it.
  fn behavior() -> Behavior<String> {
    Behaviors::receive(|ctx: &mut dyn ActorContext<String>, message: String| behavior().interpret_message(ctx, message))
  }
  assert!(behavior().is_alive());
}
