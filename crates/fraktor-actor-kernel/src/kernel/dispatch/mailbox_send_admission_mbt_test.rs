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

//! Model-based tests that replay `specs/mailbox_send_admission.qnt` traces
//! against a real mailbox via `quint-connect` (#2325).
//!
//! A normal send without the gate is the steps `Mailbox::offer_admitted`
//! takes: the announcement and the retirement go through the mailbox's real
//! [`SenderAdmissions`](super::super::SenderAdmissions), the closed check
//! reads its real status, and the push goes on its real queue. The close
//! turns the real status closed, and its drain goes on only when the real
//! admissions say that every announced sender has retired, as
//! `Mailbox::close` waits for them; a drain the admissions hold back leaves
//! the close unfinished. A reservation is the real `Mailbox::reserve`, a run
//! takes from the real queue only when the real status lets it, and the end
//! of a run lowers the real scheduled bit.
//!
//! After each step the driver compares the closed bit, the count of
//! announced senders, the queue, where each message is, the phase of each
//! sender and of the close, the scheduled bit, and the run with the model.

use alloc::{
  collections::BTreeMap,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::{
  result,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};
use std::{env, io};

use quint_connect::{Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::{Keeper, Mailbox};
use crate::kernel::{
  actor::actor_path::{ActorPath, RootActorPath},
  actor::actor_ref::{next_actor_ref, ActorRef},
  actor::address::Address,
  dispatch::{RunLimits, SenderAdmissions, Throughput, UnboundedQueue},
  executor::NoOpBoundary,
  message::{Envelope, Message},
  sync::{Arc, SpinLockFactory, Weak},
  tests::{assert_rejects_mutants, finishes_within, pick_value, run_mbt, TraceMutant},
};

const SPEC: &str = "../../crates/fraktor-actor/specs/mailbox_send_admission.qnt";
const SEED: &str = "0x2325";
const SAMPLES: usize = 300;
const STEPS: usize = 16;
// A close that waited for a sender on this thread would never return, so a
// replay that runs past this fails instead of hanging the job.
const DEADLINE: Duration = Duration::from_secs(300);
const SENDERS: [&str; 2] = ["s1", "s2"];

#[derive(Deserialize)]
struct Tag {
  tag: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AdmissionState {
  closed: bool,
  announced: i64,
  queue: Vec<String>,
  senders: BTreeMap<String, String>,
  fate: BTreeMap<String, String>,
  closer: String,
  scheduled: bool,
  run_phase: String,
  active_runs: i64,
}

impl<'de> Deserialize<'de> for AdmissionState {
  fn deserialize<D>(deserializer: D) -> result::Result<Self, D::Error>
  where
    D: Deserializer<'de>,
  {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Spec {
      closed: bool,
      announced: i64,
      queue: Vec<String>,
      senders: BTreeMap<String, Tag>,
      fate: BTreeMap<String, Tag>,
      closer: Tag,
      scheduled: bool,
      run_phase: Tag,
      active_runs: i64,
    }
    let spec = Spec::deserialize(deserializer)?;
    let tags = |map: BTreeMap<String, Tag>| map.into_iter().map(|(name, tag)| (name, tag.tag)).collect();
    Ok(Self {
      closed: spec.closed,
      announced: spec.announced,
      queue: spec.queue,
      senders: tags(spec.senders),
      fate: tags(spec.fate),
      closer: spec.closer.tag,
      scheduled: spec.scheduled,
      run_phase: spec.run_phase.tag,
      active_runs: spec.active_runs,
    })
  }
}

/// What the replayed traces reached, so the test can tell that they met
/// the close from every side.
#[derive(Default)]
struct Reached {
  refused: AtomicUsize,
  drained: AtomicUsize,
}

struct AdmissionDriver {
  reached: Arc<Reached>,
  mailbox: Arc<Mailbox<Keeper>>,
  sender: ActorRef,
  // The messages on the real queue, in the order the real queue took them.
  queue: Vec<String>,
  senders: BTreeMap<String, String>,
  fate: BTreeMap<String, String>,
  closer: String,
  run_phase: String,
  active_runs: i64,
}

impl Default for AdmissionDriver {
  fn default() -> Self {
    let root = RootActorPath::new(Address::new("fraktor", "mailbox-send-admission-mbt"));
    let sender = next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary));
    Self {
      reached: Arc::new(Reached::default()),
      mailbox: fresh_mailbox(),
      sender,
      queue: Vec::new(),
      senders: phase_map("Idle"),
      fate: phase_map("Unsent"),
      closer: "Open".to_string(),
      run_phase: "NoRun".to_string(),
      active_runs: 0,
    }
  }
}

fn fresh_mailbox() -> Arc<Mailbox<Keeper>> {
  Arc::new(Mailbox::for_actor(
    Arc::new(UnboundedQueue::new(&SpinLockFactory)),
    RunLimits::new(Throughput::new(5)),
    &SpinLockFactory,
    Weak::new(),
    Mailbox::<Keeper>::recording_refused_route(),
  ))
}

fn phase_map(phase: &str) -> BTreeMap<String, String> {
  SENDERS.iter().map(|name| (name.to_string(), phase.to_string())).collect()
}

fn named(envelope: &Envelope) -> Result<String> {
  envelope
    .message()
    .downcast_ref::<String>()
    .cloned()
    .ok_or_else(|| io::Error::other("a message that no sender of the model sent").into())
}

impl AdmissionDriver {
  fn admissions(&self) -> &SenderAdmissions {
    &self.mailbox.admissions
  }

  fn set(map: &mut BTreeMap<String, String>, who: &str, value: &str) {
    map.insert(who.to_string(), value.to_string());
  }

  fn push(&mut self, who: &str) -> Result {
    let envelope = Envelope::without_recipient(Message::new(who.to_string()), self.sender.clone());
    let classified = self.mailbox.queue.classify(envelope);
    if self.mailbox.queue.enqueue_classified(classified).is_err() {
      return Err(io::Error::other("the unbounded queue refused a message").into());
    }
    self.queue.push(who.to_string());
    Self::set(&mut self.fate, who, "Queued");
    Ok(())
  }

  fn take_message(&mut self) -> Result {
    if !self.mailbox.status.should_process_message() {
      return Err(io::Error::other("the model takes a message the status refuses").into());
    }
    let envelope = self.mailbox.queue.dequeue().ok_or_else(|| io::Error::other("the real queue is empty"))?;
    let who = named(&envelope)?;
    if self.queue.first() != Some(&who) {
      return Err(io::Error::other(format!("the real queue handed out {who} out of order")).into());
    }
    self.queue.remove(0);
    Self::set(&mut self.fate, &who, "Handled");
    Ok(())
  }

  // `Mailbox::close` drains only once every announced sender has retired;
  // until then the close is still waiting.
  fn drain(&mut self) -> Result {
    if !self.admissions().all_retired() {
      return Ok(());
    }
    for envelope in self.mailbox.queue.drain() {
      self.reached.drained.fetch_add(1, Ordering::Relaxed);
      Self::set(&mut self.fate, &named(&envelope)?, "DrainedOut");
    }
    self.queue.clear();
    self.closer = "Drained".to_string();
    Ok(())
  }
}

impl State<AdmissionDriver> for AdmissionState {
  fn from_driver(driver: &AdmissionDriver) -> Result<Self> {
    if driver.mailbox.number_of_messages() != driver.queue.len() {
      return Err(io::Error::other("the real queue holds another number of messages").into());
    }
    Ok(Self {
      closed: driver.mailbox.is_closed(),
      announced: i64::try_from(driver.admissions().announced()).expect("a small count"),
      queue: driver.queue.clone(),
      senders: driver.senders.clone(),
      fate: driver.fate.clone(),
      closer: driver.closer.clone(),
      scheduled: driver.mailbox.status.is_scheduled(),
      run_phase: driver.run_phase.clone(),
      active_runs: driver.active_runs,
    })
  }
}

impl Driver for AdmissionDriver {
  type State = AdmissionState;

  fn step(&mut self, step: &Step) -> Result {
    let who = || pick_value::<String>(step, "s");
    match step.action_taken.as_str() {
      | "init" | "step" => {
        let reached = Arc::clone(&self.reached);
        *self = Self { reached, ..Self::default() };
      },
      | "announce" => {
        self.admissions().announce();
        Self::set(&mut self.senders, &who()?, "Announced");
      },
      | "check" => {
        let sender = who()?;
        if SenderAdmissions::admits(&self.mailbox.status) {
          Self::set(&mut self.senders, &sender, "Admitted");
        } else {
          self.admissions().retire();
          self.reached.refused.fetch_add(1, Ordering::Relaxed);
          Self::set(&mut self.senders, &sender, "Refused");
          Self::set(&mut self.fate, &sender, "DeadLetter");
        }
      },
      | "push" => {
        let sender = who()?;
        self.push(&sender)?;
        Self::set(&mut self.senders, &sender, "Pushed");
      },
      | "retire" => {
        self.admissions().retire();
        Self::set(&mut self.senders, &who()?, "Reserving");
      },
      | "reserve" => {
        if self.mailbox.reserve() {
          self.run_phase = "Submitted".to_string();
          self.active_runs += 1;
        }
        Self::set(&mut self.senders, &who()?, "Done");
      },
      | "startRun" => self.run_phase = "Running".to_string(),
      | "takeMessage" => self.take_message()?,
      | "endRun" => {
        self.mailbox.set_as_idle();
        self.run_phase = "NoRun".to_string();
        self.active_runs -= 1;
      },
      | "seal" => {
        self.mailbox.status.become_closed();
        self.closer = "Sealed".to_string();
      },
      | "drain" => self.drain()?,
      | other => return Err(io::Error::other(format!("unexpected mailbox send admission action `{other}`")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_send_admission_mbt() {
  finishes_within(DEADLINE, "the replay of mailbox_send_admission", || {
    let driver = AdmissionDriver::default();
    let reached = Arc::clone(&driver.reached);
    run_mbt("mailbox_send_admission_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);
    if env::var("QUINT_SEED").is_err() {
      assert!(reached.refused.load(Ordering::Relaxed) > 0, "the traces never refused a sender after the close");
      assert!(reached.drained.load(Ordering::Relaxed) > 0, "the traces never drained a message");
    }
  });
}

type Mutant = TraceMutant<'static, AdmissionState>;

// Negative controls: each mutant breaks one rule of the model, and the real
// mailbox must reject the mutant's traces on what the rule decides (#979).
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_send_admission_mbt_rejects_each_mutant() {
  finishes_within(DEADLINE, "the mutants of mailbox_send_admission", || {
    assert_rejects_mutants(
      "mailbox_send_admission",
      SPEC,
      None,
      (SEED, SAMPLES, STEPS),
      &[
        // A close that drains while a sender is still on its way to the
        // queue, whose message then lands after the drain.
        Mutant {
          name: "drain-without-wait",
          from: "    announced == 0,\n    closer' = Drained,",
          to: "    closer' = Drained,",
          differs: |model, rust| model.closer != rust.closer,
        },
        // A sender that reads the closed bit without announcing itself, so
        // the close cannot see it.
        Mutant {
          name: "unannounced-sender",
          from: "pure val COUNTS = 1",
          to: "pure val COUNTS = 0",
          differs: |model, rust| model.announced != rust.announced,
        },
        // A close that leaves the queue's messages where they are.
        Mutant {
          name: "no-drain",
          from: "    fate' = SENDERS.mapBy(s => if (fate.get(s) == Queued) DrainedOut else fate.get(s)),\n    queue' = List(),",
          to: "    fate' = fate,\n    queue' = queue,",
          differs: |model, rust| model.queue != rust.queue,
        },
      ],
      AdmissionDriver::default,
    );
  });
}
