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

//! What a behavior did through its context, as a test kit records it.

/// Something observable a behavior did through its context, which a
/// [`BehaviorTestKit`](crate::behavior_test_kit::BehaviorTestKit) records for
/// the test to check in order.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.Effect`. The typed context
/// cannot yet spawn, watch, schedule or ask, so no effect is recorded yet;
/// those effects come with the context operations that cause them (#1333,
/// #1334, #1335, #1337).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Effect {
  /// The behavior did nothing observable.
  ///
  /// Mirrors `Effect.NoEffects`, which a test expects in place of an effect
  /// when none was recorded.
  NoEffects,
}
