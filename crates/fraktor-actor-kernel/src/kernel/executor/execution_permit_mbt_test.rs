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
//! closure, and `unwindAll` panics inside it. A system the model puts on a
//! pool is a gate whose callers wait (#256): a `call` that waits blocks its
//! worker until the holder hands the permit over, and `sleep` and `wake` run
//! the worker's next commands inside `GatedExecutor::sleep_released`. After
//! every step the driver reads, from the outside, which permits are taken
//! (`try_take_permit`) and who waits for them (`waiter_count`), and, from each
//! worker that is not blocked, which permits name its thread as their holder
//! (`holds_permit`).

use alloc::{
  collections::{BTreeMap, BTreeSet, VecDeque},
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
  tests::{
    assert_all_rejected, assert_rejects_mutants, pick_i64, pick_value, rejected_as_named, run_mbt, CondvarSignal,
    TraceMutant,
  },
};
use fraktor_actor_port::{WakeSignal, WakeSignalFactory};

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
const WAITING: i64 = 7;
const HANDED: i64 = 8;
const SLEPT: i64 = 9;
const DEFERRED: i64 = 10;
const CT_REFUSED: i64 = 11;

const SPEC: &str = "../../crates/fraktor-actor/specs/execution_permit.qnt";
const SEED: &str = "0x2a06";
const SAMPLES: usize = 100;
const STEPS: usize = 30;

const ALREADY_BORROWED: &str = "already borrowed: re-entrant or concurrent use";
const ACK_TIMEOUT: Duration = Duration::from_secs(5);
// How often the driver looks whether a worker that has not answered joined
// the waiters of a gate.
const WAIT_POLL: Duration = Duration::from_millis(2);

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
      d1: i64,
      d2: i64,
      o1: i64,
      o2: i64,
      ta11: i64,
      ta12: i64,
      ta21: i64,
      ta22: i64,
      last: i64,
    }
    let spec = Spec::deserialize(deserializer)?;
    let depth = BTreeMap::from([(1, spec.d1), (2, spec.d2)]);
    let owner = BTreeMap::from([(1, spec.o1), (2, spec.o2)]);
    let held = [((1, 1), spec.ta11), ((1, 2), spec.ta12), ((2, 1), spec.ta21), ((2, 2), spec.ta22)]
      .into_iter()
      .filter(|&(_, frame)| frame != NOT_HELD)
      .map(|(pair, _)| pair)
      .collect();
    Ok(Self { depth, owner, held, last: spec.last })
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
  CallCallingThread(i64),
  PublicationSecondLend(i64),
  DeadlineWaitProbe(i64),
  Leave,
  UnwindAll,
  Sleep,
  Wake,
  Query,
}

#[derive(Debug)]
enum Ack {
  Entered { reused: bool },
  PublicationLend { lent: bool },
  DeadlineWaitProbe { outcome: i64 },
  Refused,
  Deferred,
  Left,
  Unwound,
  Slept { system: i64 },
  Woke,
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

  fn held(&self) -> Ack {
    Ack::Held { held: [holds_permit(gate(self.gates, 1)), holds_permit(gate(self.gates, 2))], depth: self.depth.get() }
  }

  // Sleeps in the call that took the permit of `system`, as `await_envelope`
  // does, until the driver says `wake`. The model pops the frame for the
  // sleep and pushes it again on waking.
  fn sleep(&self, system: i64) -> Exit {
    let exit = gate(self.gates, system).sleep_released(|| {
      self.depth.set(self.depth.get() - 1);
      self.ack(Ack::Slept { system });
      loop {
        match self.commands.recv() {
          | Ok(Cmd::Query) => self.ack(self.held()),
          | Ok(Cmd::Wake) => return None,
          | Ok(_) => panic!("a sleeping thread only wakes"),
          | Err(_) => return Some(Exit::Stop),
        }
      }
    });
    self.depth.set(self.depth.get() + 1);
    match exit {
      | Some(exit) => exit,
      | None => {
        self.ack(Ack::Woke);
        self.serve(Some(system))
      },
    }
  }

  // Serves the commands at the current depth of the call stack, inside the
  // call into `frame`. A `call` nests one more `serve` inside
  // `Executor::lend`, so the frames of the model are the frames of this
  // thread.
  fn serve(&self, frame: Option<i64>) -> Exit {
    loop {
      let Ok(cmd) = self.commands.recv() else {
        return Exit::Stop;
      };
      match cmd {
        | Cmd::Query => self.ack(self.held()),
        | Cmd::Leave => return Exit::Leave,
        | Cmd::Sleep => return self.sleep(frame.expect("only a call sleeps")),
        | Cmd::Wake => panic!("only a sleeping thread wakes"),
        | Cmd::UnwindAll => std::panic::panic_any(UnwindAll),
        | Cmd::PublicationSecondLend(system) => {
          let lent = Executor::try_lend(gate(self.gates, system), |_| ()).is_some();
          self.ack(Ack::PublicationLend { lent });
        },
        | Cmd::CallCallingThread(system) => {
          let reused = holds_permit(gate(self.gates, system));
          let ran = Executor::try_lend_calling_thread(gate(self.gates, system), |_| {
            self.depth.set(self.depth.get() + 1);
            self.ack(Ack::Entered { reused });
            let exit = self.serve(Some(system));
            self.depth.set(self.depth.get() - 1);
            exit
          });
          match ran {
            | None => self.ack(Ack::Deferred),
            | Some(Exit::Leave) => self.ack(Ack::Left),
            | Some(Exit::Stop) => return Exit::Stop,
          }
        },
        | Cmd::DeadlineWaitProbe(system) => {
          let reused = holds_permit(gate(self.gates, system));
          let outcome = match Executor::try_lend(gate(self.gates, system), |_| ()) {
            | Some(()) if reused => REUSED,
            | Some(()) => TAKEN,
            | None => REFUSED,
          };
          self.ack(Ack::DeadlineWaitProbe { outcome });
        },
        | Cmd::Call(system) => {
          let reused = holds_permit(gate(self.gates, system));
          let entered = Cell::new(false);
          let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
            Executor::lend(gate(self.gates, system), |_| {
              entered.set(true);
              self.depth.set(self.depth.get() + 1);
              self.ack(Ack::Entered { reused });
              let exit = self.serve(Some(system));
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
        match std::panic::catch_unwind(AssertUnwindSafe(|| worker.serve(None))) {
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
    self.answer(name)
  }

  // Sends `cmd` and returns its answer, or `None` once the worker joined the
  // waiters of `gate` instead: it answers when the permit is handed to it.
  fn request_or_wait(&mut self, cmd: Cmd, name: &str, gate: &GatedExecutor, waiters: usize) -> Result<Option<Ack>> {
    self
      .commands
      .as_ref()
      .ok_or_else(|| std::io::Error::other("worker channel closed"))?
      .send(cmd)
      .map_err(std::io::Error::other)?;
    let started = std::time::Instant::now();
    while started.elapsed() < ACK_TIMEOUT {
      match self.acks.recv_timeout(WAIT_POLL) {
        | Ok(ack) => return Ok(Some(ack)),
        | Err(std::sync::mpsc::RecvTimeoutError::Timeout) if gate.waiter_count() > waiters => return Ok(None),
        | Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {},
        | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
          return Err(std::io::Error::other(format!("worker disconnected on `{name}`")).into());
        },
      }
    }
    self.timed_out = true;
    Err(std::io::Error::other(format!("worker timed out on `{name}`")).into())
  }

  fn answer(&mut self, name: &str) -> Result<Ack> {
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

impl WorkerHandle {
  fn has_finished(&self) -> bool {
    self.join.as_ref().is_none_or(std::thread::JoinHandle::is_finished)
  }

  // Closing the channel makes every nested `serve` return, so each `lend`
  // on the worker's stack returns and gives its permit back. A worker that
  // waits for a permit returns once its holder gave it back, so every
  // channel closes before any worker is joined.
  fn close(&mut self) {
    self.commands.take();
  }
}

impl PermitDriver {
  // Closes every worker's channel before any is joined, so that each holder
  // gives its permit back and each waiter or sleeper it hands the permit to
  // finishes too. A worker that does not finish in time is reported and left
  // behind instead of joined.
  fn stop(&mut self) -> Result {
    self.pause.set(false);
    self.workers.iter_mut().for_each(WorkerHandle::close);
    let deadline = std::time::Instant::now() + ACK_TIMEOUT;
    let mut stranded = Vec::new();
    let mut panicked = Vec::new();
    for (thread, worker) in THREADS.into_iter().zip(self.workers.iter_mut()) {
      while !worker.has_finished() && std::time::Instant::now() < deadline {
        std::thread::sleep(WAIT_POLL);
      }
      if !worker.has_finished() {
        worker.timed_out = true;
        stranded.push(thread);
      } else if worker.join.take().is_some_and(|join| join.join().is_err()) {
        panicked.push(thread);
      }
    }
    self.queues.clear();
    self.workers.clear();
    if !stranded.is_empty() {
      return Err(
        std::io::Error::other(format!("threads {stranded:?} did not finish once their channels closed")).into(),
      );
    }
    if !panicked.is_empty() {
      return Err(std::io::Error::other(format!("threads {panicked:?} panicked once their channels closed")).into());
    }
    Ok(())
  }
}

impl Drop for PermitDriver {
  // The last trace has no `init` after it to report a worker that never
  // finished, so the drop reports it, unless the test is already failing.
  fn drop(&mut self) {
    if let Err(error) = self.stop() {
      assert!(std::thread::panicking(), "{error}");
    }
  }
}

impl Drop for WorkerHandle {
  fn drop(&mut self) {
    self.close();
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

/// Holds back every waiter that wakes while the driver checks the permit a
/// holder just gave back, so that the check sees the permit before the
/// waiter it was handed to takes it.
#[derive(Default)]
struct Pause {
  paused: std::sync::Mutex<bool>,
  resumed: std::sync::Condvar,
}

impl Pause {
  fn set(&self, paused: bool) {
    *self.paused.lock().expect("the pause") = paused;
    self.resumed.notify_all();
  }

  fn hold(&self) {
    let paused = self.paused.lock().expect("the pause");
    drop(self.resumed.wait_while(paused, |paused| *paused).expect("the pause"));
  }
}

/// A signal that, once woken, waits until the driver lets it go on.
struct PausedSignal {
  signal: CondvarSignal,
  pause: Arc<Pause>,
}

impl WakeSignal for PausedSignal {
  fn notify(&self) {
    self.signal.notify();
  }

  fn wait(&self, max: Duration) -> bool {
    let raised = self.signal.wait(max);
    self.pause.hold();
    raised
  }
}

struct Signals(Arc<Pause>);

impl WakeSignalFactory for Signals {
  fn new_signal(&self) -> alloc::boxed::Box<dyn WakeSignal> {
    alloc::boxed::Box::new(PausedSignal { signal: CondvarSignal::new(), pause: Arc::clone(&self.0) })
  }
}

fn new_gate(pooled: bool, pause: &Arc<Pause>) -> GatedExecutor {
  if pooled {
    GatedExecutor::with_waiting(death_watch_executor(), Arc::new(Signals(Arc::clone(pause))))
  } else {
    GatedExecutor::new(death_watch_executor())
  }
}

fn new_gates(pool: &BTreeSet<i64>, pause: &Arc<Pause>) -> Gates {
  Arc::new([new_gate(pool.contains(&1), pause), new_gate(pool.contains(&2), pause)])
}

struct PermitDriver {
  gates: Gates,
  workers: Vec<WorkerHandle>,
  last: i64,
  observed: Option<PermitState>,
  // The threads that wait for each system's permit, first come first, as
  // the driver saw them join.
  queues: BTreeMap<i64, VecDeque<i64>>,
  // The system each sleeping thread sleeps in.
  sleeping: BTreeMap<i64, i64>,
  // What each worker last answered to a query. A worker that waits for a
  // permit cannot answer, and nothing it holds changes while it waits.
  held: BTreeMap<i64, ([bool; 2], i64)>,
  pause: Arc<Pause>,
  // How often each outcome was replayed, so the test can tell that the
  // traces reached all of them.
  outcomes: Arc<std::sync::Mutex<BTreeMap<i64, usize>>>,
}

impl Default for PermitDriver {
  fn default() -> Self {
    Self {
      gates: new_gates(&BTreeSet::new(), &Arc::new(Pause::default())),
      workers: Vec::new(),
      last: NONE,
      observed: None,
      queues: BTreeMap::new(),
      sleeping: BTreeMap::new(),
      held: BTreeMap::new(),
      pause: Arc::new(Pause::default()),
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
      | Ack::Entered { reused: false } | Ack::Woke => Ok(TAKEN),
      | Ack::Entered { reused: true } | Ack::PublicationLend { lent: true } => Ok(REUSED),
      | Ack::Refused | Ack::PublicationLend { lent: false } => Ok(REFUSED),
      | Ack::Deferred => Ok(DEFERRED),
      | Ack::DeadlineWaitProbe { outcome } => Ok(outcome),
      | Ack::Left | Ack::Unwound => Ok(RETURNED),
      | Ack::Slept { .. } => Ok(SLEPT),
      | Ack::Held { .. } => Err(std::io::Error::other("a query answered a step").into()),
    }
  }

  fn waits(&self, thread: i64) -> bool {
    self.queues.values().any(|queue| queue.contains(&thread))
  }

  // Sends `cmd` to `thread`, which may join the waiters of `system`.
  fn request_on(&mut self, thread: i64, system: i64, cmd: Cmd, name: &str) -> Result<i64> {
    let gates = Arc::clone(&self.gates);
    let waiters = self.queues.get(&system).map_or(0, VecDeque::len);
    match self.worker(thread)?.request_or_wait(cmd, name, gate(&gates, system), waiters)? {
      | Some(ack) => Self::outcome(ack),
      | None => {
        self.queues.entry(system).or_default().push_back(thread);
        Ok(WAITING)
      },
    }
  }

  // Takes the answer of each waiter whose permit was handed over in this
  // step, and returns whether any was. A waiter that was handed the permit
  // is held back until the permit is seen taken: a holder that left it free
  // for a moment would let a later caller in ahead of the waiter.
  fn settle_hand_overs(&mut self) -> Result<bool> {
    let checked = self.check_nothing_barges();
    self.pause.set(false);
    checked?;
    self.take_hand_overs()
  }

  fn check_nothing_barges(&self) -> Result {
    for system in SYSTEMS {
      let gate = gate(&self.gates, system);
      if self.queues.get(&system).map_or(0, VecDeque::len) > gate.waiter_count() && gate.try_take_permit().is_some() {
        return Err(
          std::io::Error::other(format!("the permit of system {system} was free before its waiter took it")).into(),
        );
      }
    }
    Ok(())
  }

  fn take_hand_overs(&mut self) -> Result<bool> {
    let mut handed = false;
    for system in SYSTEMS {
      self.settle_calling_thread_waiter(system);
      let waiting = gate(&self.gates, system).waiter_count();
      while self.queues.get(&system).map_or(0, VecDeque::len) > waiting {
        let thread = self.queues.get_mut(&system).and_then(VecDeque::pop_front).expect("a waiter");
        match self.worker(thread)?.answer("hand-over")? {
          | Ack::Entered { reused: false } | Ack::Woke => handed = true,
          | other => return Err(std::io::Error::other(format!("a waiter answered {other:?}")).into()),
        }
      }
    }
    Ok(handed)
  }

  // A caller that waits for a calling-thread run takes the permit by itself
  // once the run gives it back (#259). Waits until it has, so that the
  // hand-over is seen in the step that made it.
  fn settle_calling_thread_waiter(&self, system: i64) {
    let gate = gate(&self.gates, system);
    if gate.waits() || gate.calling_thread_run_count() > 0 {
      return;
    }
    let queued = self.queues.get(&system).map_or(0, VecDeque::len);
    let started = std::time::Instant::now();
    while queued > 0 && gate.waiter_count() >= queued && started.elapsed() < ACK_TIMEOUT {
      std::thread::sleep(WAIT_POLL);
    }
  }

  fn replayed(&mut self, outcome: i64) -> Result {
    let handed = self.settle_hand_overs()?;
    self.last = if outcome == RETURNED && handed { HANDED } else { outcome };
    *self.outcomes.lock().expect("the outcome counts").entry(self.last).or_insert(0) += 1;
    Ok(())
  }

  // Asks each worker what its thread record holds and how deep its stack
  // is, and reads from this thread which permits are taken.
  fn observe(&mut self) -> Result<PermitState> {
    let mut depth = BTreeMap::new();
    let mut held = BTreeSet::new();
    for thread in THREADS {
      if !self.waits(thread) {
        match self.worker(thread)?.request(Cmd::Query, "query")? {
          | Ack::Held { held: record, depth: frames } => {
            self.held.insert(thread, (record, frames));
          },
          | other => return Err(std::io::Error::other(format!("expected Ack::Held, got {other:?}")).into()),
        }
      }
      let (record, frames) = self.held.get(&thread).copied().unwrap_or(([false; 2], 0));
      depth.insert(thread, frames);
      for (system, holds) in SYSTEMS.into_iter().zip(record) {
        if holds {
          held.insert((thread, system));
        }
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
    // Only an initial state picks `pool`. Quint labels it `step` in a trace
    // that follows one whose last state had no action enabled (a mutant that
    // keeps a permit owned can end so), so the pick names it here.
    let action = match step.action_taken.as_str() {
      | "step" if pick_value::<BTreeSet<i64>>(step, "pool").is_ok() => "init",
      | action => action,
    };
    match action {
      | "init" | "initPooledOne" => {
        self.stop()?;
        let pool: BTreeSet<i64> = pick_value(step, "pool")?;
        self.gates = new_gates(&pool, &self.pause);
        self.workers = THREADS.iter().map(|_| WorkerHandle::spawn(Arc::clone(&self.gates))).collect();
        self.queues.clear();
        self.sleeping.clear();
        self.held.clear();
        self.last = NONE;
      },
      | "call" => {
        let thread = pick_i64(step, "t")?;
        let system = pick_i64(step, "s")?;
        let outcome = self.request_on(thread, system, Cmd::Call(system), "call")?;
        self.replayed(outcome)?;
      },
      | "callCallingThread" => {
        let thread = pick_i64(step, "t")?;
        let system = pick_i64(step, "s")?;
        let ack = self.worker(thread)?.request(Cmd::CallCallingThread(system), "callCallingThread")?;
        self.replayed(Self::outcome(ack)?)?;
      },
      | "publicationSecondLend" => {
        let thread = pick_i64(step, "t")?;
        let system = pick_i64(step, "s")?;
        let ack = self.worker(thread)?.request(Cmd::PublicationSecondLend(system), "publicationSecondLend")?;
        self.replayed(Self::outcome(ack)?)?;
      },
      | "deadlineWaitProbeWith" => {
        let thread = pick_i64(step, "t")?;
        let system = pick_i64(step, "s")?;
        let ack = self.worker(thread)?.request(Cmd::DeadlineWaitProbe(system), "deadlineWaitProbeWith")?;
        self.replayed(Self::outcome(ack)?)?;
      },
      | "leave" => {
        self.pause.set(true);
        let thread = pick_i64(step, "t")?;
        let ack = self.worker(thread)?.request(Cmd::Leave, "leave")?;
        self.replayed(Self::outcome(ack)?)?;
      },
      | "unwindAll" => {
        self.pause.set(true);
        let thread = pick_i64(step, "t")?;
        let ack = self.worker(thread)?.request(Cmd::UnwindAll, "unwindAll")?;
        self.replayed(Self::outcome(ack)?)?;
      },
      | "sleep" => {
        self.pause.set(true);
        let thread = pick_i64(step, "t")?;
        let Ack::Slept { system } = self.worker(thread)?.request(Cmd::Sleep, "sleep")? else {
          return Err(std::io::Error::other("`sleep` answered something else").into());
        };
        self.sleeping.insert(thread, system);
        self.replayed(SLEPT)?;
      },
      | "wake" => {
        let thread = pick_i64(step, "t")?;
        let system = self
          .sleeping
          .remove(&thread)
          .ok_or_else(|| std::io::Error::other(format!("thread {thread} does not sleep")))?;
        let outcome = self.request_on(thread, system, Cmd::Wake, "wake")?;
        self.replayed(outcome)?;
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
    for (outcome, name) in [
      (TAKEN, "TAKEN"),
      (REUSED, "REUSED"),
      (REFUSED, "REFUSED"),
      (RETURNED, "RETURNED"),
      (WAITING, "WAITING"),
      (HANDED, "HANDED"),
      (SLEPT, "SLEPT"),
      (DEFERRED, "DEFERRED"),
    ] {
      assert!(outcomes.get(&outcome).copied().unwrap_or(0) > 0, "the traces never replayed {name}: {outcomes:?}");
    }
  }
}

fn publication_replay(step: &str) -> Config<RunConfig> {
  fixed_replay(None, step)
}

fn fixed_replay(init: Option<&str>, step: &str) -> Config<RunConfig> {
  Config {
    test_name: step.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: init.map(str::to_string),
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

// A calling-thread run that sleeps on a system with a pool hands the permit
// to the thread that waits for it: random traces rarely reach this order, and
// a run whose mark counted a second hold kept the permit here (#259).
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_run_sleep_matches_quint() {
  let step = "stepCallingThreadSleep";
  if let Err(error) = run_test(PermitDriver::default(), fixed_replay(Some("initPooledOne"), step)) {
    panic!("{step}: {error:#}");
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

fn deadline_wait_replay(step: &str) -> Config<RunConfig> {
  Config {
    test_name: step.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: Some("initPooledOne".to_string()),
      step: Some(step.to_string()),
      max_samples: Some(1),
      max_steps: Some(3),
      seed: SEED.to_string(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn deadline_wait_try_lend_matches_quint() {
  if let Err(error) = run_test(PermitDriver::default(), deadline_wait_replay("stepDeadlineWait")) {
    panic!("stepDeadlineWait: {error:#}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn deadline_wait_rejects_blocking_lend() {
  let step = "stepDeadlineWaitBlocking";
  assert_all_rejected([rejected_as_named(
    step,
    PermitDriver::default(),
    Some("deadlineWaitProbeWith"),
    |model, rust: &PermitState| {
      model.last == WAITING
        && rust.last == REFUSED
        && model.depth == rust.depth
        && model.owner == rust.owner
        && model.held == rust.held
    },
    |observed| run_test(observed, deadline_wait_replay(step)),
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
        // Only `callStep`: `callCallingThread` reuses a held permit too.
        from: "action callStep(t: int, s: int): bool = all {\n    idle(t),\n    depthOf(t) < maxDepth,\n    lastThread' = t,\n    lastSystem' = s,\n    keepPool,\n    keepSleep,\n    keepCt,\n    if (held(t, s)) all {",
        to: "action callStep(t: int, s: int): bool = all {\n    idle(t),\n    depthOf(t) < maxDepth,\n    lastThread' = t,\n    lastSystem' = s,\n    keepPool,\n    keepSleep,\n    keepCt,\n    if (false) all {",
        differs: |model, rust| model.last != rust.last,
      },
      // An unwind gives back no permit.
      Mutant {
        name: "unwind-keeps-owner",
        from: "o1' = if (held(t, 1)) wt1 else o1,\n      o2' = if (held(t, 2)) wt2 else o2,",
        to: "o1' = o1,\n      o2' = o2,",
        differs: |model, rust| model.owner != rust.owner,
      },
      // The return of a reusing call gives back the permit taken further out.
      Mutant {
        name: "reuse-releases",
        from: "o1' = if (took and s == 1) w else o1,\n      o2' = if (took and s == 2) w else o2,",
        to: "o1' = if (s == 1) w else o1,\n      o2' = if (s == 2) w else o2,",
        differs: |model, rust| model.owner != rust.owner,
      },
      // A thread waits for a permit while it holds another (W1, #256).
      Mutant {
        name: "waits-while-holding",
        from: "action call(t: int, s: int): bool = callStep(t, s)",
        to: "action call(t: int, s: int): bool = bugCallWaitingWhileHolding(t, s)",
        differs: |model, rust| model.last == WAITING && rust.last == REFUSED,
      },
      // A permit given back is left free instead of handed to the first
      // waiter (#256).
      Mutant {
        name: "leave-barges",
        from: "action leave(t: int): bool = leaveWith(t, false)",
        to: "action leave(t: int): bool = leaveWith(t, true)",
        differs: |model, rust| model.owner != rust.owner,
      },
      // A caller is refused while a calling-thread run of another thread holds
      // the permit, as before #259's wait.
      Mutant {
        name: "refuses-calling-thread-waiter",
        from: "action call(t: int, s: int): bool = callStep(t, s)",
        to: "action call(t: int, s: int): bool = bugCallIgnoringCallingThreadRun(t, s)",
        differs: |model, rust| model.last == CT_REFUSED && rust.last == WAITING,
      },
      // A calling-thread run that gives the permit back leaves it free
      // instead of handing it to the caller that waits for it.
      Mutant {
        name: "calling-thread-run-leaves-it-free",
        from: "val w = if (took and not(barges)) waiterOf(s) else 0",
        to: "val w = if (took and not(barges) and not(isCt(s))) waiterOf(s) else 0",
        differs: |model, rust| model.owner != rust.owner,
      },
      // A thread whose calling-thread run holds a permit gives back another
      // and sleeps, as the model's `canSleep` did before `quint verify`
      // found the caller that then waits on a sleeper (#259).
      Mutant {
        name: "sleeps-ignoring-calling-thread-run",
        from: "action sleep(t: int): bool = all { canSleep(t), giveBack(t, false, true) }",
        to: "action sleep(t: int): bool = bugSleepIgnoringCallingThread(t)",
        differs: |model, rust| model.owner != rust.owner,
      },
      // A caller that waits for work sleeps holding the permit, as
      // `await_envelope` did before #256.
      Mutant {
        name: "sleeps-holding",
        from: "action sleep(t: int): bool = all { canSleep(t), giveBack(t, false, true) }",
        to: "action sleep(t: int): bool = bugSleepHolding(t)",
        differs: |model, rust| model.owner != rust.owner,
      },
    ],
    PermitDriver::default,
  );
}
