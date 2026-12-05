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

//! Model-based tests that replay `specs/mailbox_scheduling.qnt` traces against
//! [`MailboxStatus`] via `quint-connect` (#739).
//!
//! The traces are random `quint run` traces of the fixed mailbox (`init`).
//! Every change the model makes to the status word goes through a real
//! [`MailboxStatus`]: the senders' and the run's reservations read
//! `can_be_scheduled` and then call `set_as_scheduled`, system messages raise
//! the flag, the run lowers it, applies `Suspend`, `Resume`, and `Terminate`,
//! and ends with `set_as_idle`. The rest of the model (the two queues, and
//! where each sender, controller, and worker is in its steps) is kept by the
//! driver as the model keeps it, and it moves on the answers the status gives:
//! whether a reservation may go on, whether its `fetch_or` won, and whether a
//! message to the mailbox meets a closed one.
//!
//! After each step the driver compares the status word, the queues, the
//! submissions, and the phase of every sender, controller, and worker with
//! the model. Once the mailbox is closed, only `closed` is compared: the other
//! bits of the word mean nothing then, as `MailboxStatus` documents.
//!
//! The steps inside one run of the real `Mailbox::run` (between `take` and
//! `finishFetchOr`) have no point where another thread can be let in from a
//! test, so the run is not replayed on a real mailbox here; the status word is
//! the part of the model that both sides share step by step.

use alloc::{
  collections::{BTreeMap, VecDeque},
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::sync::atomic::{AtomicUsize, Ordering};

use quint_connect::{Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use crate::kernel::{
  dispatch::mailbox_status::MailboxStatus,
  sync::Arc,
  tests::{assert_rejects_mutants, pick_value, run_mbt, TraceMutant},
};

const SPEC: &str = "../../crates/fraktor-actor/specs/mailbox_scheduling.qnt";
const SEED: &str = "0x2a07";
const SAMPLES: usize = 300;
// The default Rust backend of quint can fail on this spec past about 25
// steps (see the spec's header), so the traces stay at 20.
const STEPS: usize = 20;

const SENDERS: [&str; 2] = ["s1", "s2"];
const WORKERS: [&str; 2] = ["w1", "w2"];
const REGISTRANTS: [&str; 3] = ["c1", "c2", "p"];
const PARENT: &str = "p";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Kind {
  Suspend,
  Resume,
  Terminate,
}

/// The status word as the model sees it; `None` once the mailbox is closed.
#[derive(Clone, Debug, PartialEq, Eq)]
struct OpenStatus {
  scheduled: bool,
  suspend_count: i64,
  sys_flag: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SchedulingState {
  closed: bool,
  open: Option<OpenStatus>,
  queue: i64,
  sys: Vec<Kind>,
  submitted: i64,
  senders: BTreeMap<String, String>,
  regs: BTreeMap<String, String>,
  workers: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct Tag {
  tag: String,
}

#[derive(Deserialize)]
struct Phased {
  phase: Tag,
}

#[derive(Deserialize)]
struct SysEntry {
  kind: Kind,
}

impl<'de> Deserialize<'de> for SchedulingState {
  fn deserialize<D>(deserializer: D) -> core::result::Result<Self, D::Error>
  where
    D: Deserializer<'de>,
  {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct St {
      closed: bool,
      scheduled: bool,
      suspend_count: i64,
      sys_flag: bool,
      queue: i64,
      sys: Vec<SysEntry>,
      submitted: i64,
    }
    #[derive(Deserialize)]
    struct Spec {
      st: St,
      senders: BTreeMap<String, Phased>,
      regs: BTreeMap<String, Phased>,
      workers: BTreeMap<String, Phased>,
    }
    let spec = Spec::deserialize(deserializer)?;
    let phases = |map: BTreeMap<String, Phased>| map.into_iter().map(|(name, who)| (name, who.phase.tag)).collect();
    let st = spec.st;
    Ok(Self {
      closed: st.closed,
      open: (!st.closed).then_some(OpenStatus {
        scheduled: st.scheduled,
        suspend_count: st.suspend_count,
        sys_flag: st.sys_flag,
      }),
      queue: st.queue,
      sys: st.sys.into_iter().map(|entry| entry.kind).collect(),
      submitted: st.submitted,
      senders: phases(spec.senders),
      regs: phases(spec.regs),
      workers: phases(spec.workers),
    })
  }
}

/// The `op` of `outside`: a system message, or the end of the system.
enum Outside {
  System(Kind),
  Stop,
}

fn pick_outside(step: &Step) -> Result<Outside> {
  #[derive(Deserialize)]
  struct OSystem {
    value: Kind,
  }
  let tag: Tag = pick_value(step, "op")?;
  match tag.tag.as_str() {
    | "OSystem" => Ok(Outside::System(pick_value::<OSystem>(step, "op")?.value)),
    | "OStop" => Ok(Outside::Stop),
    | other => Err(std::io::Error::other(format!("unknown outside operation {other}")).into()),
  }
}

struct SchedulingDriver {
  status: MailboxStatus,
  queue: i64,
  sys: VecDeque<Kind>,
  submitted: i64,
  senders: BTreeMap<String, String>,
  regs: BTreeMap<String, String>,
  workers: BTreeMap<String, String>,
  // How many reservations the status let through, so the test can tell that
  // the traces reached the status from every caller.
  wins: Arc<AtomicUsize>,
}

impl Default for SchedulingDriver {
  fn default() -> Self {
    Self {
      status: MailboxStatus::new(),
      queue: 0,
      sys: VecDeque::new(),
      submitted: 0,
      senders: BTreeMap::new(),
      regs: BTreeMap::new(),
      workers: BTreeMap::new(),
      wins: Arc::new(AtomicUsize::new(0)),
    }
  }
}

fn phase_map(names: &[&str], phase: &str) -> BTreeMap<String, String> {
  names.iter().map(|name| (name.to_string(), phase.to_string())).collect()
}

impl SchedulingDriver {
  fn reset(&mut self) {
    self.status = MailboxStatus::new();
    self.queue = 0;
    self.sys.clear();
    self.submitted = 0;
    self.senders = phase_map(&SENDERS, "SReady");
    self.regs = phase_map(&REGISTRANTS, "RIdle");
    self.workers = phase_map(&WORKERS, "Free");
  }

  /// `canBeScheduledForExecution`, asked of the real status.
  fn may_schedule(&self) -> bool {
    self.status.can_be_scheduled(|| self.queue > 0, || !self.sys.is_empty())
  }

  /// The `fetch_or` of a reservation.
  fn fetch_or(&mut self) {
    if self.status.set_as_scheduled() {
      self.submitted += 1;
      self.wins.fetch_add(1, Ordering::Relaxed);
    }
  }

  fn set(map: &mut BTreeMap<String, String>, who: &str, phase: &str) {
    map.insert(who.to_string(), phase.to_string());
  }

  /// A system message from outside or from the parent: enqueued, with the
  /// flag raised, inside the gate; a closed mailbox hands it to dead letters.
  fn system_send(&mut self, from: &str, kind: Kind) {
    if self.status.is_closed() {
      return;
    }
    self.sys.push_back(kind);
    self.status.raise_system_flag();
    Self::set(&mut self.regs, from, "RReading");
  }

  /// Applies one system message the run took from the queue.
  fn apply(&mut self, kind: Kind) {
    match kind {
      | Kind::Suspend => {
        self.status.suspend();
      },
      | Kind::Resume => {
        self.status.resume();
      },
      | Kind::Terminate => self.close(),
    }
  }

  /// Closing moves what the mailbox holds to dead letters.
  fn close(&mut self) {
    self.status.become_closed();
    self.queue = 0;
    self.sys.clear();
  }

  fn take_system(&mut self) -> Result<Kind> {
    self.sys.pop_front().ok_or_else(|| std::io::Error::other("the system queue is empty").into())
  }

  /// The guard of a run that unwinds: the flag goes up again when system
  /// messages wait, and the scheduled bit comes down.
  fn unwind(&mut self, worker: &str) {
    if !self.sys.is_empty() {
      self.status.raise_system_flag();
    }
    self.status.set_as_idle();
    Self::set(&mut self.workers, worker, "Rescheduling");
  }
}

impl State<SchedulingDriver> for SchedulingState {
  fn from_driver(driver: &SchedulingDriver) -> Result<Self> {
    let closed = driver.status.is_closed();
    Ok(Self {
      closed,
      open: (!closed).then(|| OpenStatus {
        scheduled: driver.status.is_scheduled(),
        suspend_count: i64::try_from(driver.status.suspend_count()).expect("a small suspend count"),
        sys_flag: driver.status.has_system_messages(),
      }),
      queue: driver.queue,
      sys: driver.sys.iter().copied().collect(),
      submitted: driver.submitted,
      senders: driver.senders.clone(),
      regs: driver.regs.clone(),
      workers: driver.workers.clone(),
    })
  }
}

impl Driver for SchedulingDriver {
  type State = SchedulingState;

  fn step(&mut self, step: &Step) -> Result {
    let who = |name: &str| pick_value::<String>(step, name);
    match step.action_taken.as_str() {
      // quint labels the initial state of some traces `step`; a `step` later
      // in a trace would reset the driver and fail the next comparison.
      | "init" | "step" => self.reset(),
      | "send" => {
        let sender = who("s")?;
        if self.status.is_closed() {
          Self::set(&mut self.senders, &sender, "SReady");
        } else {
          self.queue += 1;
          Self::set(&mut self.senders, &sender, "SRegistering");
        }
      },
      | "register" => {
        let next = if self.may_schedule() { "SFetching" } else { "SReady" };
        Self::set(&mut self.senders, &who("s")?, next);
      },
      | "fetchOr" => {
        self.fetch_or();
        Self::set(&mut self.senders, &who("s")?, "SReady");
      },
      | "outside" => match pick_outside(step)? {
        | Outside::System(kind) => self.system_send(&who("c")?, kind),
        | Outside::Stop => {
          // The end of the system closes the mailbox outside every run and
          // takes the waiting run out of the pool.
          self.close();
          self.submitted = 0;
        },
      },
      | "decide" => self.system_send(PARENT, Kind::Resume),
      | "regRead" => {
        let next = if self.may_schedule() { "RFetching" } else { "RIdle" };
        Self::set(&mut self.regs, &who("r")?, next);
      },
      | "regFetchOr" => {
        self.fetch_or();
        Self::set(&mut self.regs, &who("r")?, "RIdle");
      },
      | "take" => {
        self.submitted -= 1;
        Self::set(&mut self.workers, &who("w")?, "Running");
      },
      | "clearSysFlag" => self.status.clear_system_flag(),
      | "processSystem" => {
        let kind = self.take_system()?;
        self.apply(kind);
      },
      | "drainDone" => {},
      | "startInvoke" => {
        if !self.status.should_process_message() {
          return Err(std::io::Error::other("the model takes a message the status refuses").into());
        }
        self.queue -= 1;
        Self::set(&mut self.workers, &who("w")?, "Invoking");
      },
      | "endInvoke" => Self::set(&mut self.workers, &who("w")?, "Running"),
      | "failInvoke" => {
        self.status.suspend();
        Self::set(&mut self.workers, &who("w")?, "Running");
      },
      | "decideFinish" | "yieldRun" => Self::set(&mut self.workers, &who("w")?, "Finishing"),
      | "finishIdle" => {
        self.status.set_as_idle();
        Self::set(&mut self.workers, &who("w")?, "Rescheduling");
      },
      | "finishRegister" => {
        let next = if self.may_schedule() { "Refetching" } else { "Free" };
        Self::set(&mut self.workers, &who("w")?, next);
      },
      | "finishFetchOr" => {
        self.fetch_or();
        Self::set(&mut self.workers, &who("w")?, "Free");
      },
      | "panicInvoke" => self.unwind(&who("w")?),
      | "panicSystem" => {
        self.take_system()?;
        self.unwind(&who("w")?);
      },
      | "failSystem" => {
        let kind = self.take_system()?;
        self.apply(kind);
        self.status.suspend();
      },
      | other => return Err(std::io::Error::other(format!("unexpected mailbox scheduling action `{other}`")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_scheduling_mbt() {
  let driver = SchedulingDriver::default();
  let wins = Arc::clone(&driver.wins);
  run_mbt("mailbox_scheduling_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);
  if std::env::var("QUINT_SEED").is_err() {
    assert!(wins.load(Ordering::Relaxed) > 0, "the traces never won a reservation");
  }
}

type Mutant = TraceMutant<'static, SchedulingState>;

// Negative controls: each mutant changes one rule of the status part of the
// model, and the real status must reject the mutant's traces on what the rule
// decides (#979).
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_scheduling_mbt_rejects_each_mutant() {
  assert_rejects_mutants(
    "mailbox_scheduling",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      // A fetch_or that also submits when the scheduled bit was already set.
      Mutant {
        name: "submits-twice",
        from: "if (not(s.closed) and not(s.scheduled))",
        to: "if (not(s.closed))",
        differs: |model, rust| model.submitted != rust.submitted,
      },
      // A Resume that takes the suspend count below zero.
      Mutant {
        name: "resume-below-zero",
        from: "| Resume => { ...rest, suspendCount: if (rest.suspendCount > 0) rest.suspendCount - 1 else 0 }",
        to: "| Resume => { ...rest, suspendCount: rest.suspendCount - 1 }",
        // Only an open mailbox has a suspend count; a difference in being
        // closed alone is not one in the count.
        differs: |model, rust| match (&model.open, &rust.open) {
          | (Some(model), Some(rust)) => model.suspend_count != rust.suspend_count,
          | _ => false,
        },
      },
      // A suspended mailbox that is scheduled for normal messages too.
      Mutant {
        name: "suspended-runs-for-messages",
        from: "not(s.closed) and (if (s.suspendCount == 0) s.queue > 0 or s.sys.length() > 0 else s.sys.length() > 0)",
        to: "not(s.closed) and (s.queue > 0 or s.sys.length() > 0)",
        // canBeScheduled decides the next phase of the sender, registrant or
        // worker that reads it.
        differs: |model, rust| {
          (&model.senders, &model.regs, &model.workers) != (&rust.senders, &rust.regs, &rust.workers)
        },
      },
    ],
    SchedulingDriver::default,
  );
}
