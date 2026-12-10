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

//! 1:1 model-based tests replaying `specs/termination_drive_handoff.qnt`
//! against the drive of the end that [`SystemLifecycle`] holds, with each
//! settle decided by [`TerminationSettleDecision::decide`] (#2317).
//!
//! The request, the drive, the owed settle and the hand-off run on the real
//! lifecycle and decision. The pool's work (a run, a drained internal task)
//! is the driver's bookkeeping: what the pool does with an end request is
//! checked on a real system by the queued-executor regressions in
//! `crates/fraktor-actor/tests/dispatcher_pool_test.rs`, which reject the
//! `dropWake` and `dropDrainSettle` mutants of the spec. This replay rejects
//! `dropOwed`.

use alloc::{format, string::String};

use fraktor_actor_kernel_domain::executor::{TerminationSettleDecision, TerminationSettleInput};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::kernel::executor::system_lifecycle::SystemLifecycle;
use crate::kernel::tests::{assert_rejects_mutants, pick_i64, run_mbt, TraceMutant};

use std::io;
const SPEC: &str = "../../crates/fraktor-actor/specs/termination_drive_handoff.qnt";
const SEED: &str = "0x2317";
const SAMPLES: usize = 200;
const STEPS: usize = 16;

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TerminationDriveHandoffState {
  end_requested: bool,
  shutdown_task: bool,
  pool_ticket: bool,
  driver: i64,
  entered: bool,
  checked: bool,
  run_active: bool,
  runner: i64,
  run_started: bool,
  stage_complete: bool,
  settle1: bool,
  settle2: bool,
  settle3: bool,
  advanced: bool,
  last_action: String,
  last_decision: String,
}

struct TerminationDriveHandoffDriver {
  lifecycle: SystemLifecycle,
  // The context the last drive was taken by; `driver` reads the lifecycle.
  driving: i64,
  shutdown_task: bool,
  pool_ticket: bool,
  entered: bool,
  checked: bool,
  run_active: bool,
  runner: i64,
  run_started: bool,
  stage_complete: bool,
  settle: [bool; 3],
  advanced: bool,
  last_action: &'static str,
  last_decision: &'static str,
}

impl Default for TerminationDriveHandoffDriver {
  fn default() -> Self {
    Self {
      lifecycle: SystemLifecycle::new(),
      driving: 0,
      shutdown_task: true,
      pool_ticket: false,
      entered: false,
      checked: false,
      run_active: false,
      runner: 0,
      run_started: false,
      stage_complete: false,
      settle: [false; 3],
      advanced: false,
      last_action: "init",
      last_decision: "none",
    }
  }
}

impl TerminationDriveHandoffDriver {
  fn slot(thread: i64) -> Result<usize> {
    match thread {
      | 1..=3 => Ok(usize::try_from(thread - 1).expect("thread 1 to 3")),
      | other => Err(io::Error::other(format!("unexpected thread `{other}`")).into()),
    }
  }

  fn context(thread: i64) -> Result<Option<usize>> {
    Ok(Some(Self::slot(thread)? + 1))
  }

  fn end_requested(&self) -> bool {
    self.lifecycle.is_end_requested() || self.lifecycle.end().is_some()
  }

  /// Settles as `ExecutorState::settle_decision_from` does: the domain
  /// decision, and an owed drive when the decision turns a settle away that
  /// nothing else holds back.
  fn settle(&mut self, thread: i64) -> Result<()> {
    let decision = TerminationSettleDecision::decide(TerminationSettleInput {
      active_runs: usize::from(self.run_active),
      driving_callbacks: false,
      is_terminating: self.lifecycle.is_terminating(),
      fatal_shutdown_requested: false,
      finish_ready: false,
      end_requested: self.end_requested(),
      reserved: false,
      manual_empty: true,
    });
    self.last_decision = match decision {
      | TerminationSettleDecision::AdvanceEnd => {
        self.lifecycle.begin_terminating(Self::context(thread)?);
        self.driving = thread;
        self.entered = true;
        self.checked = false;
        "Drive"
      },
      | TerminationSettleDecision::Idle if !self.run_active && self.lifecycle.is_terminating() => {
        self.lifecycle.owe_drive(Self::context(thread)?);
        "TurnedAway"
      },
      | TerminationSettleDecision::Idle => "Idle",
      | TerminationSettleDecision::DriveFatalShutdown | TerminationSettleDecision::FinishSystem => {
        return Err(io::Error::other("no fatal shutdown or finish is modelled").into());
      },
    };
    self.settle[Self::slot(thread)?] = false;
    Ok(())
  }

  /// The drive checks its stage: a complete one moves the end on and the
  /// drive ends with it.
  fn check(&mut self) {
    if self.stage_complete {
      self.lifecycle.end_terminating();
      self.advanced = true;
      self.last_decision = "Advanced";
    } else {
      self.checked = true;
      self.last_decision = "Incomplete";
    }
  }

  /// The drive lets go, and settles once more when a settle was owed to it.
  fn let_go(&mut self, thread: i64) -> Result<()> {
    let owed = self.lifecycle.finish_drive();
    self.checked = false;
    if owed {
      self.settle[Self::slot(thread)?] = true;
    }
    self.last_decision = if owed { "Redrive" } else { "Released" };
    Ok(())
  }
}

impl Driver for TerminationDriveHandoffDriver {
  type State = TerminationDriveHandoffState;

  fn step(&mut self, step: &Step) -> Result<()> {
    self.last_action = match step.action_taken.as_str() {
      | "init" | "initWith" | "initDropWake" | "initDropDrainSettle" | "initDropOwed" => {
        *self = Self::default();
        return Ok(());
      },
      | "callerRequestsEnd" => {
        self.lifecycle.request_end();
        self.pool_ticket = true;
        "callerRequestsEnd"
      },
      | "shutdownTaskRequestsEnd" => {
        self.lifecycle.request_end();
        self.shutdown_task = false;
        self.pool_ticket = true;
        self.settle[Self::slot(pick_i64(step, "t")?)?] = true;
        "shutdownTaskRequestsEnd"
      },
      | "drainPoolTicket" => {
        self.pool_ticket = false;
        self.settle[Self::slot(pick_i64(step, "t")?)?] = true;
        "drainPoolTicket"
      },
      | "startRun" => {
        self.run_active = true;
        self.runner = pick_i64(step, "t")?;
        self.run_started = true;
        "startRun"
      },
      | "finishRun" => {
        self.run_active = false;
        self.stage_complete = true;
        self.settle[Self::slot(self.runner)?] = true;
        self.runner = 0;
        "finishRun"
      },
      | "settle" => {
        self.settle(pick_i64(step, "t")?)?;
        "settle"
      },
      | "check" => {
        self.check();
        "check"
      },
      | "letGo" => {
        self.let_go(pick_i64(step, "t")?)?;
        "letGo"
      },
      | "callerCalls" => {
        self.settle[0] = true;
        "callerCalls"
      },
      | "stutter" => "stutter",
      | action => {
        return Err(io::Error::other(format!("unexpected action `{action}`")).into());
      },
    };
    Ok(())
  }
}

impl State<TerminationDriveHandoffDriver> for TerminationDriveHandoffState {
  fn from_driver(driver: &TerminationDriveHandoffDriver) -> Result<Self> {
    Ok(Self {
      end_requested: driver.end_requested(),
      shutdown_task: driver.shutdown_task,
      pool_ticket: driver.pool_ticket,
      driver: if driver.lifecycle.is_terminating() { driver.driving } else { 0 },
      entered: driver.entered,
      checked: driver.checked,
      run_active: driver.run_active,
      runner: driver.runner,
      run_started: driver.run_started,
      stage_complete: driver.stage_complete,
      settle1: driver.settle[0],
      settle2: driver.settle[1],
      settle3: driver.settle[2],
      advanced: driver.advanced,
      last_action: String::from(driver.last_action),
      last_decision: String::from(driver.last_decision),
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn termination_drive_handoff_matches_quint_spec() {
  run_mbt(
    stringify!(termination_drive_handoff_matches_quint_spec),
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    TerminationDriveHandoffDriver::default(),
  );
}

type Mutant = TraceMutant<'static, TerminationDriveHandoffState>;

/// The model before the redrive lets the turned-away settle go; the
/// lifecycle owes it to the driver, which settles once more.
fn drop_owed_differs(model: &TerminationDriveHandoffState, rust: &TerminationDriveHandoffState) -> bool {
  model.last_action == "letGo" && model.last_decision == "Released" && rust.last_decision == "Redrive"
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn termination_drive_handoff_rejects_each_mutant() {
  assert_rejects_mutants(
    stringify!(termination_drive_handoff_matches_quint_spec),
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[Mutant {
      name: "drop-owed",
      from: "action init = initWith(\"fixed\")",
      to: "action init = initWith(\"dropOwed\")",
      differs: drop_owed_differs,
    }],
    TerminationDriveHandoffDriver::default,
  );
}
