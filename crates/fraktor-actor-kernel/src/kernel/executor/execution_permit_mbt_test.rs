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

//! Model-based tests that replay `specs/execution_permit.qnt` traces against
//! [`Executor::lend`] and [`Executor::try_lend`] on [`GatedExecutor`]s via
//! `quint-connect`.
//!
//! Each thread of the model is a worker thread whose call stack holds the
//! nested `lend` calls of the trace: a `call` lends the executor to a closure
//! that waits for the next command, `leave` returns from the innermost
//! closure, and `unwindAll` panics inside it. After every step the driver
//! reads, from the outside, which permits are taken (`try_take_permit`), and,
//! from each worker, which permits name its thread as their holder
//! (`holds_permit`).

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::{cell::Cell, panic::AssertUnwindSafe, time::Duration};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

use super::death_watch_executor;
use crate::kernel::{
  executor::{executor_value::Executor, gated_executor::GatedExecutor},
  sync::Arc,
  tests::{assert_all_rejected, assert_rejects_mutants, pick_i64, rejected_as_named, run_mbt, TraceMutant},
};

// Threads and systems are 1 and 2 in the model; 0 is "no owner".
const THREADS: [i64; 2] = [1, 2];
const SYSTEMS: [i64; 2] = [1, 2];
// `NOT_HELD` of the model: the record of a permit that is not held.
const NOT_HELD: i64 = 3;
// `last` of the model.
const NONE: i64 = 0;
const TAKEN: i64 = 1;
const REUSED: i64 = 2;
const REFUSED: i64 = 3;
const RETURNED: i64 = 4;

const SPEC: &str = "../../crates/fraktor-actor/specs/execution_permit.qnt";
const SEED: &str = "0x2a06";
const SAMPLES: usize = 100;
const STEPS: usize = 30;

const ALREADY_BORROWED: &str = "already borrowed: re-entrant or concurrent use";
const ACK_TIMEOUT: Duration = Duration::from_secs(5);

/// The state the driver compares: the depth of each call stack, the owner of
/// each permit, the (thread, system) pairs whose thread record holds the
/// permit, and the outcome of the last step. The frames themselves
/// (`frameSys`, `frameTake`, and the frame index in `takenAt`) are not
/// observable from the outside and are left out.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PermitState {
  depth: BTreeMap<i64, i64>,
  owner: BTreeMap<i64, i64>,
  held: BTreeSet<(i64, i64)>,
  last: i64,
}

impl<'de> Deserialize<'de> for PermitState {
  fn deserialize<D>(deserializer: D) -> core::result::Result<Self, D::Error>
  where
    D: Deserializer<'de>,
  {
    #[derive(Deserialize)]
    struct Spec {
      depth: BTreeMap<i64, i64>,
      owner: BTreeMap<i64, i64>,
      #[serde(rename = "takenAt")]
      taken_at: BTreeMap<(i64, i64), i64>,
      last: i64,
    }
    let spec = Spec::deserialize(deserializer)?;
    let held = spec.taken_at.into_iter().filter(|&(_, frame)| frame != NOT_HELD).map(|(pair, _)| pair).collect();
    Ok(Self { depth: spec.depth, owner: spec.owner, held, last: spec.last })
  }
}

type Gates = Arc<[GatedExecutor; 2]>;

/// Whether the calling thread holds the permit of `gate` further out on its
/// call stack, as the gate records it.
fn holds_permit(gate: &GatedExecutor) -> bool {
  gate.is_held_by(gate.declared_context())
}

fn gate(gates: &Gates, system: i64) -> &GatedExecutor {
  &gates[usize::try_from(system - 1).expect("systems are 1 and 2")]
}

enum Cmd {
  Call(i64),
  PublicationSecondLend(i64),
  Leave,
  UnwindAll,
  Query,
}

#[derive(Debug)]
enum Ack {
  Entered { reused: bool },
  PublicationLend { lent: bool },
  Refused,
  Left,
  Unwound,
  Held { held: [bool; 2], depth: i64 },
}

/// The panic `unwindAll` raises inside the innermost call.
struct UnwindAll;

/// How the commands at one depth of a worker's call stack end.
enum Exit {
  /// `leave`: the innermost call returns.
  Leave,
  /// The driver dropped the worker; every call returns.
  Stop,
}

struct Worker<'a> {
  gates: &'a Gates,
  commands: &'a std::sync::mpsc::Receiver<Cmd>,
  acks: &'a std::sync::mpsc::Sender<Ack>,
  depth: &'a Cell<i64>,
}

impl Worker<'_> {
  fn ack(&self, ack: Ack) {
    let _ = self.acks.send(ack);
  }

  // Serves the commands at the current depth of the call stack. A `call`
  // nests one more `serve` inside `Executor::lend`, so the frames of the
  // model are the frames of this thread.
  fn serve(&self) -> Exit {
    loop {
      let Ok(cmd) = self.commands.recv() else {
        return Exit::Stop;
      };
      match cmd {
        | Cmd::Query => self.ack(Ack::Held {
          held: [holds_permit(gate(self.gates, 1)), holds_permit(gate(self.gates, 2))],
          depth: self.depth.get(),
        }),
        | Cmd::Leave => return Exit::Leave,
        | Cmd::UnwindAll => std::panic::panic_any(UnwindAll),
        | Cmd::PublicationSecondLend(system) => {
          let lent = Executor::try_lend(gate(self.gates, system), |_| ()).is_some();
          self.ack(Ack::PublicationLend { lent });
        },
        | Cmd::Call(system) => {
          let reused = holds_permit(gate(self.gates, system));
          let entered = Cell::new(false);
          let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
            Executor::lend(gate(self.gates, system), |_| {
              entered.set(true);
              self.depth.set(self.depth.get() + 1);
              self.ack(Ack::Entered { reused });
              let exit = self.serve();
              self.depth.set(self.depth.get() - 1);
              exit
            })
          }));
          match outcome {
            | Ok(Exit::Leave) => self.ack(Ack::Left),
            | Ok(Exit::Stop) => return Exit::Stop,
            // The call never reached its closure: another thread holds the
            // permit and `lend` refused at once.
            | Err(payload) if !entered.get() => {
              assert_eq!(panic_text(payload.as_ref()), ALREADY_BORROWED, "a refused call panics with the refusal");
              self.ack(Ack::Refused);
            },
            // `unwindAll` unwinds through every call of this thread.
            | Err(payload) => std::panic::resume_unwind(payload),
          }
        },
      }
    }
  }
}

fn panic_text(payload: &(dyn std::any::Any + Send)) -> String {
  payload
    .downcast_ref::<&str>()
    .map(|text| (*text).to_string())
    .or_else(|| payload.downcast_ref::<String>().cloned())
    .unwrap_or_default()
}

struct WorkerHandle {
  commands: Option<std::sync::mpsc::Sender<Cmd>>,
  acks: std::sync::mpsc::Receiver<Ack>,
  join: Option<std::thread::JoinHandle<()>>,
  timed_out: bool,
}

impl WorkerHandle {
  fn spawn(gates: Gates) -> Self {
    let (cmd_tx, cmd_rx) = std::sync::mpsc::channel::<Cmd>();
    let (ack_tx, ack_rx) = std::sync::mpsc::channel::<Ack>();
    let join = std::thread::spawn(move || {
      let depth = Cell::new(0);
      let worker = Worker { gates: &gates, commands: &cmd_rx, acks: &ack_tx, depth: &depth };
      loop {
        match std::panic::catch_unwind(AssertUnwindSafe(|| worker.serve())) {
          | Ok(Exit::Stop) => break,
          | Ok(Exit::Leave) => panic!("`leave` with no call on the stack"),
          | Err(payload) => {
            assert!(payload.downcast_ref::<UnwindAll>().is_some(), "only `unwindAll` unwinds a worker");
            depth.set(0);
            worker.ack(Ack::Unwound);
          },
        }
      }
    });
    Self { commands: Some(cmd_tx), acks: ack_rx, join: Some(join), timed_out: false }
  }

  fn request(&mut self, cmd: Cmd, name: &str) -> Result<Ack> {
    self
      .commands
      .as_ref()
      .ok_or_else(|| std::io::Error::other("worker channel closed"))?
      .send(cmd)
      .map_err(std::io::Error::other)?;
    match self.acks.recv_timeout(ACK_TIMEOUT) {
      | Ok(ack) => Ok(ack),
      | Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
        self.timed_out = true;
        Err(std::io::Error::other(format!("worker timed out on `{name}`")).into())
      },
      | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
        Err(std::io::Error::other(format!("worker disconnected on `{name}`")).into())
      },
    }
  }
}

impl Drop for WorkerHandle {
  fn drop(&mut self) {
    // Closing the channel makes every nested `serve` return, so each `lend`
    // on the worker's stack returns and gives its permit back.
    self.commands.take();
    if let Some(join) = self.join.take() {
      if !self.timed_out {
        let _ = join.join();
      }
    }
  }
}

// The owner of a permit that is taken while no single thread record holds
// it. The model has no such state, so the comparison fails on it.
const NO_SINGLE_HOLDER: i64 = -1;

fn new_gates() -> Gates {
  Arc::new([GatedExecutor::new(death_watch_executor()), GatedExecutor::new(death_watch_executor())])
}

struct PermitDriver {
  gates: Gates,
  workers: Vec<WorkerHandle>,
  last: i64,
  observed: Option<PermitState>,
  // How often each outcome was replayed, so the test can tell that the
  // traces reached all of them.
  outcomes: Arc<std::sync::Mutex<BTreeMap<i64, usize>>>,
}

impl Default for PermitDriver {
  fn default() -> Self {
    Self {
      gates: new_gates(),
      workers: Vec::new(),
      last: NONE,
      observed: None,
      outcomes: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
    }
  }
}

impl PermitDriver {
  fn worker(&mut self, thread: i64) -> Result<&mut WorkerHandle> {
    usize::try_from(thread - 1)
      .ok()
      .and_then(|index| self.workers.get_mut(index))
      .ok_or_else(|| std::io::Error::other(format!("no worker for thread {thread}")).into())
  }

  fn outcome(ack: Ack) -> Result<i64> {
    match ack {
      | Ack::Entered { reused: false } => Ok(TAKEN),
      | Ack::Entered { reused: true } | Ack::PublicationLend { lent: true } => Ok(REUSED),
      | Ack::Refused | Ack::PublicationLend { lent: false } => Ok(REFUSED),
      | Ack::Left | Ack::Unwound => Ok(RETURNED),
      | Ack::Held { .. } => Err(std::io::Error::other("a query answered a step").into()),
    }
  }

  fn replayed(&mut self, ack: Ack) -> Result {
    self.last = Self::outcome(ack)?;
    *self.outcomes.lock().expect("the outcome counts").entry(self.last).or_insert(0) += 1;
    Ok(())
  }

  // Asks each worker what its thread record holds and how deep its stack
  // is, and reads from this thread which permits are taken.
  fn observe(&mut self) -> Result<PermitState> {
    let mut depth = BTreeMap::new();
    let mut held = BTreeSet::new();
    for thread in THREADS {
      match self.worker(thread)?.request(Cmd::Query, "query")? {
        | Ack::Held { held: record, depth: frames } => {
          depth.insert(thread, frames);
          for (system, holds) in SYSTEMS.into_iter().zip(record) {
            if holds {
              held.insert((thread, system));
            }
          }
        },
        | other => return Err(std::io::Error::other(format!("expected Ack::Held, got {other:?}")).into()),
      }
    }
    let mut owner = BTreeMap::new();
    for system in SYSTEMS {
      let taken = gate(&self.gates, system).try_take_permit().is_none();
      let holders: Vec<i64> = THREADS.into_iter().filter(|&thread| held.contains(&(thread, system))).collect();
      let observed = match (taken, holders.as_slice()) {
        | (false, _) => 0,
        | (true, [thread]) => *thread,
        | (true, _) => NO_SINGLE_HOLDER,
      };
      owner.insert(system, observed);
    }
    Ok(PermitState { depth, owner, held, last: self.last })
  }
}

impl State<PermitDriver> for PermitState {
  fn from_driver(driver: &PermitDriver) -> Result<Self> {
    // Asking a worker needs `&mut`, so `step` observes and keeps the result.
    driver.observed.clone().ok_or_else(|| std::io::Error::other("no observation for this step").into())
  }
}

impl Driver for PermitDriver {
  type State = PermitState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => {
        self.workers.clear();
        self.gates = new_gates();
        self.workers = THREADS.iter().map(|_| WorkerHandle::spawn(Arc::clone(&self.gates))).collect();
        self.last = NONE;
      },
      | "call" => {
        let thread = pick_i64(step, "t")?;
        let system = pick_i64(step, "s")?;
        let ack = self.worker(thread)?.request(Cmd::Call(system), "call")?;
        self.replayed(ack)?;
      },
      | "publicationSecondLend" => {
        let thread = pick_i64(step, "t")?;
        let system = pick_i64(step, "s")?;
        let ack = self.worker(thread)?.request(Cmd::PublicationSecondLend(system), "publicationSecondLend")?;
        self.replayed(ack)?;
      },
      | "leave" => {
        let thread = pick_i64(step, "t")?;
        let ack = self.worker(thread)?.request(Cmd::Leave, "leave")?;
        self.replayed(ack)?;
      },
      | "unwindAll" => {
        let thread = pick_i64(step, "t")?;
        let ack = self.worker(thread)?.request(Cmd::UnwindAll, "unwindAll")?;
        self.replayed(ack)?;
      },
      | other => return Err(std::io::Error::other(format!("unexpected execution permit action `{other}`")).into()),
    }
    self.observed = Some(self.observe()?);
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn execution_permit_mbt() {
  let driver = PermitDriver::default();
  let outcomes = Arc::clone(&driver.outcomes);
  run_mbt("execution_permit_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);
  if std::env::var("QUINT_SEED").is_err() {
    let outcomes = outcomes.lock().expect("the outcome counts");
    for (outcome, name) in [(TAKEN, "TAKEN"), (REUSED, "REUSED"), (REFUSED, "REFUSED"), (RETURNED, "RETURNED")] {
      assert!(outcomes.get(&outcome).copied().unwrap_or(0) > 0, "the traces never replayed {name}: {outcomes:?}");
    }
  }
}

fn publication_replay(step: &str) -> Config<RunConfig> {
  Config {
    test_name: step.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(1),
      max_steps: Some(3),
      seed: SEED.to_string(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn publication_second_lend_matches_quint() {
  for step in ["stepPublication", "stepPublicationFromAnotherContext"] {
    if let Err(error) = run_test(PermitDriver::default(), publication_replay(step)) {
      panic!("{step}: {error:#}");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn publication_second_lend_rejects_missing_reuse() {
  let step = "stepPublicationWithoutReuse";
  assert_all_rejected([rejected_as_named(
    step,
    PermitDriver::default(),
    Some("publicationSecondLend"),
    |model, rust: &PermitState| {
      model.last == REFUSED
        && rust.last == REUSED
        && model.depth == rust.depth
        && model.owner == rust.owner
        && model.held == rust.held
    },
    |observed| run_test(observed, publication_replay(step)),
  )]);
}

type Mutant = TraceMutant<'static, PermitState>;

// Negative controls: each mutant breaks one rule of the model, and the real
// executor must reject the mutant's traces at the first step that differs, on
// what the rule decides (#979).
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn execution_permit_mbt_rejects_each_mutant() {
  assert_rejects_mutants(
    "execution_permit",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      // A same-thread call into a held system is refused, as before #688.
      Mutant {
        name: "refuses-reentry",
        from: "if (held(t, s)) all {",
        to: "if (false) all {",
        differs: |model, rust| model.last != rust.last,
      },
      // An unwind gives back no permit.
      Mutant {
        name: "unwind-keeps-owner",
        from: "owner' = systems.mapBy(s => if (held(t, s)) 0 else owner.get(s)),",
        to: "owner' = owner,",
        differs: |model, rust| model.owner != rust.owner,
      },
      // The return of a reusing call gives back the permit taken further out.
      Mutant {
        name: "reuse-releases",
        from: "owner' = if (took) owner.set(s, 0) else owner,",
        to: "owner' = owner.set(s, 0),",
        differs: |model, rust| model.owner != rust.owner,
      },
    ],
    PermitDriver::default,
  );
}
