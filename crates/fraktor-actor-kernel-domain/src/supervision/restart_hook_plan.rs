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

//! The pure hook and fatal-flag judgment for actor recreation.

/// Pure decision plan for a restart (`fault_recreate` / `finish_recreate`).
///
/// Mirrors `post_restart_supervision.qnt` (`restarted`) and `failure_cause.qnt`
/// (`postRestartWrapsADecidedCause`):
/// - `pre_restart` runs only when the cell is not already marked fatally failed;
/// - the fatal flag is sticky once a `post_restart` failure occurs (a `pre_restart`
///   panic does not set it, and a later successful restart does not clear it);
/// - a failed `post_restart` reports a `PostRestart` failure wrapping the
///   original restart cause.
#[derive(Clone, Copy)]
pub struct RestartHookPlan {
  /// Whether `pre_restart` should run on the old instance.
  pub run_pre_restart: bool,
  /// The cell's fatal flag after `finish_recreate` completes.
  pub next_fatal: bool,
  /// Whether a `PostRestart` failure must be reported to the parent.
  pub report_post_restart_failure: bool,
  /// Whether the reported `PostRestart` failure wraps the original restart cause.
  pub wraps_original_cause: bool,
}

impl RestartHookPlan {
  /// Returns whether `pre_restart` runs for a cell with fatal state `is_failed_fatally`.
  pub const fn should_run_pre_restart(is_failed_fatally: bool) -> bool {
    Self::evaluate(is_failed_fatally, true).run_pre_restart
  }

  /// Evaluates the hook execution and fatal-flag transition for a restart.
  pub const fn evaluate(is_failed_fatally: bool, post_restart_ok: bool) -> Self {
    match (is_failed_fatally, post_restart_ok) {
      | (false, true) => Self {
        run_pre_restart: true,
        next_fatal: false,
        report_post_restart_failure: false,
        wraps_original_cause: false,
      },
      | (false, false) => {
        Self { run_pre_restart: true, next_fatal: true, report_post_restart_failure: true, wraps_original_cause: true }
      },
      | (true, true) => Self {
        run_pre_restart: false,
        next_fatal: true,
        report_post_restart_failure: false,
        wraps_original_cause: false,
      },
      | (true, false) => {
        Self { run_pre_restart: false, next_fatal: true, report_post_restart_failure: true, wraps_original_cause: true }
      },
    }
  }
}
