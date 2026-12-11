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

//! 1:1 model-based tests replaying `specs/pool_drain_idle.qnt` against
//! [`PoolDrainDecision::decide`] via `quint-connect` (#2242, #2486).

use alloc::{format, string::String};

use fraktor_actor_kernel_domain::executor::PoolDrainDecision;
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::kernel::tests::{assert_rejects_mutants, run_mbt, TraceMutant};

use std::io;
const SPEC: &str = "../../crates/fraktor-actor/specs/pool_drain_idle.qnt";
const SEED: &str = "0x2242";
const SAMPLES: usize = 120;
const STEPS: usize = 12;

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PoolDrainIdleState {
  queue_len: i64,
  in_flight: i64,
  deferred: i64,
  completed_epoch: i64,
  observed_epoch: i64,
  has_driven: bool,
  terminate_requested: bool,
  terminate_started: bool,
  termination_completed: bool,
  caller_returned: bool,
  other_moving: bool,
  last_action: String,
  last_decision: String,
}

struct PoolDrainIdleDriver {
  queue_len: i64,
  in_flight: i64,
  deferred: i64,
  completed_epoch: i64,
  observed_epoch: i64,
  has_driven: bool,
  terminate_requested: bool,
  terminate_started: bool,
  termination_completed: bool,
  caller_returned: bool,
  other_moving: bool,
  last_action: &'static str,
  last_decision: &'static str,
}

impl Default for PoolDrainIdleDriver {
  fn default() -> Self {
    Self {
      queue_len: 0,
      in_flight: 0,
      deferred: 0,
      completed_epoch: 0,
      observed_epoch: 0,
      has_driven: false,
      terminate_requested: false,
      terminate_started: false,
      termination_completed: false,
      caller_returned: false,
      other_moving: false,
      last_action: "init",
      last_decision: "none",
    }
  }
}

fn decision_name(decision: PoolDrainDecision) -> &'static str {
  match decision {
    | PoolDrainDecision::DrainQueued => "DrainQueued",
    | PoolDrainDecision::WaitForWorkers => "WaitForWorkers",
    | PoolDrainDecision::Redrive => "Redrive",
    | PoolDrainDecision::Idle => "Idle",
  }
}

impl Driver for PoolDrainIdleDriver {
  type State = PoolDrainIdleState;

  fn step(&mut self, step: &Step) -> Result<()> {
    match step.action_taken.as_str() {
      | "init" | "initWith" | "initIgnoreInFlight" | "initIgnoreDeferred" | "initIgnoreEpoch" | "initIgnoreMoving" => {
        *self = Self::default();
      },
      | "startTerminate" => {
        self.queue_len += 1;
        self.terminate_requested = true;
        self.last_action = "startTerminate";
      },
      | "workerPopInternal" => {
        self.queue_len -= 1;
        self.in_flight += 1;
        self.last_action = "workerPopInternal";
      },
      | "workerFinishInternal" => {
        self.in_flight -= 1;
        self.completed_epoch += 1;
        self.terminate_started = true;
        self.last_action = "workerFinishInternal";
      },
      | "callerDrainQueued" => {
        self.queue_len -= 1;
        self.has_driven = false;
        self.terminate_started = true;
        self.last_action = "callerDrainQueued";
        self.last_decision = "DrainQueued";
      },
      | "workerFinishTerminationDeferred" => {
        self.deferred = 1;
        self.last_action = "workerFinishTerminationDeferred";
      },
      | "workerCompleteDeferred" => {
        self.deferred -= 1;
        self.completed_epoch += 1;
        self.termination_completed = true;
        self.last_action = "workerCompleteDeferred";
      },
      | "callerRunEnd" => {
        self.observed_epoch = self.completed_epoch;
        self.has_driven = true;
        if self.terminate_started && self.deferred == 0 && !self.other_moving {
          self.termination_completed = true;
        }
        self.last_action = "callerRunEnd";
      },
      | "callerCheckDrain" => {
        let decision = PoolDrainDecision::decide(
          self.queue_len == 0,
          usize::try_from(self.in_flight).expect("non-negative in_flight"),
          usize::try_from(self.deferred).expect("non-negative deferred"),
          self.completed_epoch != self.observed_epoch,
          self.other_moving,
        );
        self.has_driven = false;
        self.caller_returned = decision == PoolDrainDecision::Idle;
        self.last_decision = decision_name(decision);
        self.last_action = "callerCheckDrain";
      },
      | "otherBeginsMove" => {
        self.other_moving = true;
        self.last_action = "otherBeginsMove";
      },
      | "otherFinishesMove" => {
        self.other_moving = false;
        self.termination_completed = true;
        self.last_action = "otherFinishesMove";
      },
      | "stutter" => {
        self.last_action = "stutter";
      },
      | action => {
        return Err(io::Error::other(format!("unexpected action `{action}`")).into());
      },
    }
    Ok(())
  }
}

impl State<PoolDrainIdleDriver> for PoolDrainIdleState {
  fn from_driver(driver: &PoolDrainIdleDriver) -> Result<Self> {
    Ok(Self {
      queue_len: driver.queue_len,
      in_flight: driver.in_flight,
      deferred: driver.deferred,
      completed_epoch: driver.completed_epoch,
      observed_epoch: driver.observed_epoch,
      has_driven: driver.has_driven,
      terminate_requested: driver.terminate_requested,
      terminate_started: driver.terminate_started,
      termination_completed: driver.termination_completed,
      caller_returned: driver.caller_returned,
      other_moving: driver.other_moving,
      last_action: String::from(driver.last_action),
      last_decision: String::from(driver.last_decision),
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn pool_drain_idle_matches_quint_spec() {
  run_mbt(
    stringify!(pool_drain_idle_matches_quint_spec),
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    PoolDrainIdleDriver::default(),
  );
}

type Mutant = TraceMutant<'static, PoolDrainIdleState>;

fn ignore_in_flight_differs(model: &PoolDrainIdleState, rust: &PoolDrainIdleState) -> bool {
  model.last_action == "callerCheckDrain"
    && model.queue_len == 0
    && model.in_flight > 0
    && model.last_decision != "WaitForWorkers"
    && rust.last_decision == "WaitForWorkers"
}

fn ignore_deferred_differs(model: &PoolDrainIdleState, rust: &PoolDrainIdleState) -> bool {
  model.last_action == "callerCheckDrain"
    && model.queue_len == 0
    && model.deferred > 0
    && model.last_decision != "WaitForWorkers"
    && rust.last_decision == "WaitForWorkers"
}

fn ignore_epoch_differs(model: &PoolDrainIdleState, rust: &PoolDrainIdleState) -> bool {
  model.last_action == "callerCheckDrain"
    && model.queue_len == 0
    && model.in_flight == 0
    && model.deferred == 0
    && model.completed_epoch != model.observed_epoch
    && model.last_decision == "Idle"
    && rust.last_decision == "Redrive"
    && model.caller_returned
    && !rust.caller_returned
}

fn ignore_moving_differs(model: &PoolDrainIdleState, rust: &PoolDrainIdleState) -> bool {
  model.last_action == "callerCheckDrain"
    && model.queue_len == 0
    && model.in_flight == 0
    && model.deferred == 0
    && model.other_moving
    && model.last_decision == "Idle"
    && rust.last_decision == "Redrive"
    && model.caller_returned
    && !rust.caller_returned
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn pool_drain_idle_rejects_each_mutant() {
  assert_rejects_mutants(
    stringify!(pool_drain_idle_matches_quint_spec),
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      Mutant {
        name: "ignore-in-flight",
        from: "initWith(\"fixed\")",
        to: "initWith(\"ignoreInFlight\")",
        differs: ignore_in_flight_differs,
      },
      Mutant {
        name: "ignore-deferred",
        from: "initWith(\"fixed\")",
        to: "initWith(\"ignoreDeferred\")",
        differs: ignore_deferred_differs,
      },
      Mutant {
        name: "ignore-epoch",
        from: "initWith(\"fixed\")",
        to: "initWith(\"ignoreEpoch\")",
        differs: ignore_epoch_differs,
      },
      Mutant {
        name: "ignore-moving",
        from: "initWith(\"fixed\")",
        to: "initWith(\"ignoreMoving\")",
        differs: ignore_moving_differs,
      },
    ],
    PoolDrainIdleDriver::default,
  );
}
