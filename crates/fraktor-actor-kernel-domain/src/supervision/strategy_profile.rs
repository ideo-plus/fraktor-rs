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

//! The pure shape of a supervisor strategy inspected during strategy selection.

/// The two boolean properties of a `SupervisorStrategy` that
/// `Executor::choose_decision` inspects when selecting a deciding strategy.
#[derive(Clone, Copy)]
pub struct StrategyProfile {
  /// Whether the strategy applies to all direct children (`AllForOne`).
  pub is_all_for_one: bool,
  /// Whether the strategy carries a user-installed custom decider.
  pub has_custom_decider: bool,
}

impl StrategyProfile {
  /// Creates a strategy profile from its all-for-one and custom-decider flags.
  pub const fn new(is_all_for_one: bool, has_custom_decider: bool) -> Self {
    Self { is_all_for_one, has_custom_decider }
  }
}
