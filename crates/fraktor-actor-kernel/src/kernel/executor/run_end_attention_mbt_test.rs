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

//! 1:1 model-based tests replaying `specs/run_end_attention.qnt` against the
//! [`SettleAttention`] that [`SystemLifecycle`] raises, with each settle that
//! reads it raised decided by [`TerminationSettleDecision::decide`] (#2323).
//!
//! The request raises the attention through the real lifecycle, and a settle
//! skips exactly when the real attention is lowered, as
//! `SharedTables::advance_end_once` does. The runs' frames are the driver's
//! bookkeeping; the frames on a real system are checked by
//! `run_end_skips_the_lock_until_the_end_is_asked_for` and by the C2 tests
//! of `executor_value_test.rs`. This replay rejects `checkBeforeLeave` and
//! `raiseLate`.

use alloc::{format, string::String};

use fraktor_actor_kernel_domain::executor::{TerminationSettleDecision, TerminationSettleInput};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::kernel::executor::{settle_attention::SettleAttention, system_lifecycle::SystemLifecycle};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_rejects_mutants, pick_i64, run_mbt, TraceMutant};

use std::io;
const SPEC: &str = "../../crates/fraktor-actor/specs/run_end_attention.qnt";
const SEED: &str = "0x2323";
const SAMPLES: usize = 300;
const STEPS: usize = 14;

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunEndAttentionState {
  active_runs: i64,
  depth1: i64,
  depth2: i64,
  settle1: bool,
  settle2: bool,
  end_requested: bool,
  attention: bool,
  requester: i64,
  driven: bool,
  last_action: String,
  last_decision: String,
}

struct RunEndAttentionDriver {
  attention: Arc<SettleAttention>,
  lifecycle: SystemLifecycle,
  depth: [i64; 2],
  settle: [bool; 2],
  requester: i64,
  driven: bool,
  last_action: &'static str,
  last_decision: &'static str,
}

impl Default for RunEndAttentionDriver {
  fn default() -> Self {
    let attention = Arc::new(SettleAttention::new());
    let lifecycle = SystemLifecycle::new(Arc::clone(&attention));
    Self {
      attention,
      lifecycle,
      depth: [0; 2],
      settle: [false; 2],
      requester: 0,
      driven: false,
      last_action: "init",
      last_decision: "none",
    }
  }
}

impl RunEndAttentionDriver {
  fn slot(thread: i64) -> Result<usize> {
    match thread {
      | 1 | 2 => Ok(usize::try_from(thread - 1).expect("thread 1 or 2")),
      | other => Err(io::Error::other(format!("unexpected thread `{other}`")).into()),
    }
  }

  fn active_runs(&self) -> i64 {
    self.depth.iter().sum()
  }

  fn end_requested(&self) -> bool {
    self.lifecycle.is_end_requested() || self.lifecycle.end().is_some()
  }

  /// Settles as `SharedTables::advance_end_once` does for `context`: the
  /// attention first, then the decision under the lock.
  fn settle(&mut self, context: usize) -> &'static str {
    if !self.attention.needs_settle() {
      return "Skipped";
    }
    let active_runs = usize::try_from(self.active_runs()).expect("a count of runs");
    let decision = TerminationSettleDecision::decide(TerminationSettleInput {
      active_runs,
      driving_callbacks: false,
      is_terminating: self.lifecycle.is_terminating(),
      fatal_shutdown_requested: self.lifecycle.is_fatal_shutdown_requested(),
      finish_ready: self.lifecycle.is_finish_ready(),
      end_requested: self.end_requested(),
      reserved: self.lifecycle.is_reserved(),
      manual_empty: true,
    });
    if decision == TerminationSettleDecision::AdvanceEnd {
      self.lifecycle.begin_terminating(Some(context));
      self.driven = true;
      "Drive"
    } else {
      "Idle"
    }
  }
}

impl Driver for RunEndAttentionDriver {
  type State = RunEndAttentionState;

  fn step(&mut self, step: &Step) -> Result<()> {
    self.last_decision = "none";
    self.last_action = match step.action_taken.as_str() {
      | "init" | "initWith" | "initCheckBeforeLeave" | "initRaiseLate" => {
        *self = Self::default();
        return Ok(());
      },
      | "startRun" => {
        self.depth[Self::slot(pick_i64(step, "t")?)?] += 1;
        "startRun"
      },
      | "peek" => "peek",
      | "leaveRun" => {
        let slot = Self::slot(pick_i64(step, "t")?)?;
        self.depth[slot] -= 1;
        self.settle[slot] = true;
        "leaveRun"
      },
      | "settleAfterRun" => {
        let slot = Self::slot(pick_i64(step, "t")?)?;
        self.settle[slot] = false;
        self.last_decision = self.settle(slot + 1);
        "settleAfterRun"
      },
      | "requestEnd" => {
        self.lifecycle.request_end();
        self.requester = 1;
        "requestEnd"
      },
      | "raiseAttention" => "raiseAttention",
      | "requesterSettles" => {
        self.last_decision = self.settle(3);
        self.requester = 2;
        "requesterSettles"
      },
      | "stutter" => "stutter",
      | action => {
        return Err(io::Error::other(format!("unexpected action `{action}`")).into());
      },
    };
    Ok(())
  }
}

impl State<RunEndAttentionDriver> for RunEndAttentionState {
  fn from_driver(driver: &RunEndAttentionDriver) -> Result<Self> {
    Ok(Self {
      active_runs: driver.active_runs(),
      depth1: driver.depth[0],
      depth2: driver.depth[1],
      settle1: driver.settle[0],
      settle2: driver.settle[1],
      end_requested: driver.end_requested(),
      attention: driver.attention.needs_settle(),
      requester: driver.requester,
      driven: driver.driven,
      last_action: String::from(driver.last_action),
      last_decision: String::from(driver.last_decision),
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn run_end_attention_matches_quint_spec() {
  run_mbt(
    stringify!(run_end_attention_matches_quint_spec),
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    RunEndAttentionDriver::default(),
  );
}

type Mutant = TraceMutant<'static, RunEndAttentionState>;

/// The model that reads the attention in the frame skips a settle the
/// lifecycle's raised attention lets through.
fn check_before_leave_differs(model: &RunEndAttentionState, rust: &RunEndAttentionState) -> bool {
  model.last_action == "settleAfterRun" && model.last_decision == "Skipped" && rust.last_decision != "Skipped"
}

/// The model that raises the attention after the request's section shows it
/// lowered where the lifecycle has raised it with the request.
fn raise_late_differs(model: &RunEndAttentionState, rust: &RunEndAttentionState) -> bool {
  model.last_action == "requestEnd" && !model.attention && rust.attention
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn run_end_attention_rejects_each_mutant() {
  assert_rejects_mutants(
    stringify!(run_end_attention_matches_quint_spec),
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      Mutant {
        name: "check-before-leave",
        from: "action init = initWith(\"fixed\")",
        to: "action init = initWith(\"checkBeforeLeave\")",
        differs: check_before_leave_differs,
      },
      Mutant {
        name: "raise-late",
        from: "action init = initWith(\"fixed\")",
        to: "action init = initWith(\"raiseLate\")",
        differs: raise_late_differs,
      },
    ],
    RunEndAttentionDriver::default,
  );
}
