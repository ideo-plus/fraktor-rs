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

//! Model-based tests that replay `specs/bounded_stash.qnt` traces against
//! [`Executor`](super::super::Executor)'s bounded stash and mailbox paths
//! via `quint-connect`.

use alloc::{format, vec::Vec};
use core::{
  result,
  sync::atomic::{AtomicU8, Ordering},
};
use std::io;

use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Driver, Result, State, Step,
};
use serde::{de::Error, Deserialize, Deserializer};

use super::{
  death_watch_executor, AcquireCell, Actor, ActorContext, ActorRef, Envelope, EventStreamBus, Executor, Message, Next,
  Props, Terminated,
};
use crate::kernel::{
  actor::{
    dispatch_settings::{DispatchSettings, MailboxDefinition, MailboxKind, PushTimeout},
    supervision::ActorError,
    DeadLetter, SuppressedDeadLetter,
  },
  event::EventClass,
  sync::Arc,
  tests::{
    assert_all_rejected, assert_rejects_mutants, assert_rejects_run_mutants, rejected_as_named, run_mbt_with_step,
    RunMutant, TraceMutant,
  },
};

const SPEC: &str = "../../crates/fraktor-actor/specs/bounded_stash.qnt";
const SEED: &str = "0x12345";
const TERMINATED_RUN: &str = "overflowedTerminatedIsReceivedOnceTest";
const STASH_CAP: usize = 3;
const MAILBOX_CAP: usize = 3;
const MODE_HANDLE: u8 = 0;
const MODE_STASH: u8 = 1;
const MODE_RESEND: u8 = 2;
const TERMINATED_ID: i64 = 0;

struct Unstash;

#[derive(Default)]
struct NoticeReplay {
  original: Option<Message>,
  receives: i64,
}

fn message_id(message: &Message) -> i64 {
  if message.is::<Terminated>() {
    TERMINATED_ID
  } else {
    *message.downcast_ref::<i64>().expect("ordinary bounded_stash messages are i64 ids")
  }
}

struct ControlledStasher {
  mode: Arc<AtomicU8>,
  handled: Arc<spin::Mutex<Vec<i64>>>,
  notice: Arc<spin::Mutex<NoticeReplay>>,
}

impl Actor for ControlledStasher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<Unstash>() {
      context.unstash_all();
      return Ok(());
    }
    match self.mode.load(Ordering::SeqCst) {
      | MODE_STASH => {
        if context.try_stash().is_err() {
          self.handled.lock().push(message_id(&message));
        } else if message.is::<Terminated>() {
          self.notice.lock().original = Some(message);
        }
      },
      | MODE_HANDLE => {
        self.handled.lock().push(message_id(&message));
      },
      | MODE_RESEND => {
        assert!(message.is::<Terminated>());
        self.notice.lock().receives += 1;
      },
      | other => panic!("unexpected stash actor mode `{other}`"),
    };
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    context.unstash_all();
    Ok(())
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct BoundedStashState {
  #[serde(deserialize_with = "deserialize_stash")]
  stashed: Vec<i64>,
  #[serde(deserialize_with = "deserialize_dead_letters")]
  dead: Vec<i64>,
  handled: Vec<i64>,
  #[serde(rename = "nextId")]
  next_id: i64,
  stopped: bool,
  #[serde(rename = "resentReceives")]
  resent_receives: i64,
}

fn deserialize_stash<'de, D: Deserializer<'de>>(deserializer: D) -> result::Result<Vec<i64>, D::Error> {
  #[derive(Deserialize)]
  struct Buffer {
    count: usize,
    slots: Vec<i64>,
  }

  let Buffer { count, mut slots } = Buffer::deserialize(deserializer)?;
  if slots.len() < count {
    return Err(D::Error::custom("stash count exceeds its slot count"));
  }
  slots.truncate(count);
  Ok(slots)
}

fn deserialize_dead_letters<'de, D: Deserializer<'de>>(deserializer: D) -> result::Result<Vec<i64>, D::Error> {
  #[derive(Deserialize)]
  struct DeadLetters {
    count: usize,
    entries: Vec<(usize, i64)>,
  }

  let DeadLetters { count, mut entries } = DeadLetters::deserialize(deserializer)?;
  entries.sort_unstable();
  if entries.len() != count || entries.iter().enumerate().any(|(index, (position, _))| index != *position) {
    return Err(D::Error::custom("invalid dead-letter publication indices"));
  }
  Ok(entries.into_iter().map(|(_, id)| id).collect())
}

struct BoundedStashDriver {
  executor: Executor,
  _dead_letter_bus: EventStreamBus,
  actor: ActorRef,
  sender: ActorRef,
  mode: Arc<AtomicU8>,
  handled: Arc<spin::Mutex<Vec<i64>>>,
  dead: Arc<spin::Mutex<Vec<i64>>>,
  notice: Arc<spin::Mutex<NoticeReplay>>,
  next_id: i64,
}

impl Default for BoundedStashDriver {
  fn default() -> Self {
    Self::with_mailbox_kind(MailboxKind::Bounded)
  }
}

impl BoundedStashDriver {
  fn with_mailbox_kind(kind: MailboxKind) -> Self {
    let executor = death_watch_executor();
    let mut settings = DispatchSettings::new();
    settings
      .define_dispatcher(
        "bounded3",
        MailboxDefinition::bounded(MAILBOX_CAP, STASH_CAP).with_push_timeout(PushTimeout::ZERO),
      )
      .set_dispatcher_mailbox_kind("bounded3", kind);
    executor.set_dispatch_settings(settings);

    let dead_letter_bus = EventStreamBus::new();
    executor.set_dead_letter_bus(dead_letter_bus.downgrade());
    let dead = Arc::new(spin::Mutex::new(Vec::new()));
    let dead_inbox = Arc::clone(&dead);
    let collector =
      executor.function_ref("mbtBoundedStashDeadLetters", move |_: Option<&ActorRef>, message: Message| {
        if let Some(dl) = message.downcast_ref::<DeadLetter>() {
          if let Some(id) = dl.message().downcast_ref::<i64>() {
            dead_inbox.lock().push(*id);
          }
        } else if message.downcast_ref::<SuppressedDeadLetter>().is_some_and(|dl| dl.message().is::<Terminated>()) {
          dead_inbox.lock().push(TERMINATED_ID);
        }
      });
    dead_letter_bus.subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>());
    dead_letter_bus.subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>());

    let mode = Arc::new(AtomicU8::new(MODE_HANDLE));
    let handled = Arc::new(spin::Mutex::new(Vec::new()));
    let notice = Arc::new(spin::Mutex::new(NoticeReplay::default()));
    let actor = executor
      .try_spawn_user(
        Props::new({
          let mode = Arc::clone(&mode);
          let handled = Arc::clone(&handled);
          let notice = Arc::clone(&notice);
          move || ControlledStasher {
            mode: Arc::clone(&mode),
            handled: Arc::clone(&handled),
            notice: Arc::clone(&notice),
          }
        })
        .with_dispatcher("bounded3"),
        None,
      )
      .expect("spawn bounded stash actor");
    let sender = executor.try_spawn_user(Props::new(|| super::Guardian), None).expect("spawn sender");
    // Process initial SystemMessage::Create so the actor is live before step 1.
    executor.run_until_idle();

    Self { executor, _dead_letter_bus: dead_letter_bus, actor, sender, mode, handled, dead, notice, next_id: 0 }
  }

  fn stashed_ids(&self) -> Vec<i64> {
    self
      .executor
      .mailbox_of(&self.actor)
      .and_then(|mailbox| {
        mailbox.with_cell(|cell| cell.stash().iter().map(|(_, envelope)| message_id(envelope.message())).collect())
      })
      .unwrap_or_default()
  }

  fn is_stopped(&self) -> bool {
    self.executor.mailbox_of(&self.actor).is_none_or(|mailbox| mailbox.is_closed())
  }

  fn queued_len(&self) -> usize {
    self.executor.mailbox_of(&self.actor).map_or(0, |mailbox| mailbox.number_of_messages())
  }

  fn tell_next(&mut self) {
    self.actor.send_message(Message::new(self.next_id), self.sender.clone());
    self.next_id += 1;
  }

  fn stash_terminated(&mut self) {
    self.executor.watch(&self.actor, &self.sender);
    self.executor.run_until_idle();
    self.mode.store(MODE_STASH, Ordering::SeqCst);
    self.executor.stop(&self.sender);
    self.executor.run_until_idle();
    assert!(self.notice.lock().original.is_some(), "the actor must receive the original Terminated");
    self.next_id += 1;
  }

  fn unstash_all(&self) {
    // Invoke the command as the current delivery, leaving the queued backlog in place.
    let mailbox = self.executor.mailbox_of(&self.actor).expect("the stash actor has a mailbox");
    let AcquireCell::Acquired(mut cell) = mailbox.acquire_cell_for_run() else {
      panic!("the stash actor's cell is available between steps");
    };
    let envelope = Envelope::without_recipient(Message::new(Unstash), self.sender.clone());
    let outcome = self.executor.invoke(&mut cell, &mailbox, envelope);
    mailbox.put_back_cell(cell);
    assert!(matches!(outcome, Next::Continue));
  }

  fn resend_terminated(&self) {
    let original = self.notice.lock().original.clone().expect("the original Terminated was stashed");
    self.mode.store(MODE_RESEND, Ordering::SeqCst);
    self.actor.send_message(original, self.sender.clone());
    self.executor.run_until_idle();
  }
}

impl State<BoundedStashDriver> for BoundedStashState {
  fn from_driver(driver: &BoundedStashDriver) -> Result<Self> {
    let stashed = driver.stashed_ids();
    let dead = driver.dead.lock().clone();
    let handled = driver.handled.lock().clone();
    let stopped = driver.is_stopped();
    let expected_queued = (driver.next_id as usize)
      .checked_sub(stashed.len() + dead.len() + handled.len())
      .ok_or_else(|| io::Error::other("message accounting underflow"))?;
    let actual_queued = driver.queued_len();
    if actual_queued != expected_queued {
      return Err(
        io::Error::other(format!("mailbox length mismatch: actual={actual_queued}, expected={expected_queued}")).into(),
      );
    }
    let resent_receives = driver.notice.lock().receives;
    Ok(Self { stashed, dead, handled, next_id: driver.next_id, stopped, resent_receives })
  }
}

impl Driver for BoundedStashDriver {
  type State = BoundedStashState;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "Init" => *self = Self::default(),
      | "Tell" => self.tell_next(),
      | "StashTerminated" => self.stash_terminated(),
      | "StashNext" => {
        self.mode.store(MODE_STASH, Ordering::SeqCst);
        let ran = self.executor.run_one();
        if !ran {
          return Err(io::Error::other("stashNext expected one queued message to run").into());
        }
      },
      | "UnstashAll" => self.unstash_all(),
      | "HandleOne" => {
        self.mode.store(MODE_HANDLE, Ordering::SeqCst);
        let ran = self.executor.run_one();
        if !ran {
          return Err(io::Error::other("handleOne expected one queued message to run").into());
        }
      },
      | "Stop" => {
        self.executor.stop(&self.actor);
        self.executor.run_until_idle();
      },
      | "ResendTerminated" => self.resend_terminated(),
      | action => {
        return Err(io::Error::other(format!("unexpected action `{action}`")).into());
      },
    }
    Ok(())
  }
}

#[test]
fn an_overflowed_unstashed_terminated_can_be_received_once() {
  let mut driver = BoundedStashDriver::default();
  driver.stash_terminated();
  for _ in 0..MAILBOX_CAP {
    driver.tell_next();
  }
  assert_eq!(driver.queued_len(), MAILBOX_CAP);
  driver.unstash_all();
  assert_eq!(*driver.dead.lock(), [TERMINATED_ID], "the original Terminated overflowed to dead letters");
  driver.mode.store(MODE_HANDLE, Ordering::SeqCst);
  driver.executor.run_until_idle();

  driver.resend_terminated();
  assert_eq!(driver.notice.lock().receives, 1, "the first resend must reach receive");
  driver.resend_terminated();
  assert_eq!(driver.notice.lock().receives, 1, "the first delivery must consume the registration");
}

#[test]
fn a_mailbox_without_front_insertion_does_not_reregister_terminated() {
  let mut driver = BoundedStashDriver::with_mailbox_kind(MailboxKind::BoundedControlAware);
  driver.stash_terminated();
  assert_eq!(driver.queued_len(), 0, "the mailbox has room when it refuses front insertion");
  driver.unstash_all();
  assert_eq!(*driver.dead.lock(), [TERMINATED_ID]);

  driver.resend_terminated();
  assert_eq!(driver.notice.lock().receives, 0, "front insertion is unsupported by this mailbox");
}

fn named_run(run: &str) -> Config<TestConfig> {
  Config {
    test_name: run.into(),
    gen_config: TestConfig { spec: SPEC.into(), main: None, test: run.into(), max_samples: Some(1), seed: SEED.into() },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bounded_stash_matches_quint_spec() {
  for run in [TERMINATED_RUN, "overflowDropsTheOldestTest", "stopReturnsTheStashInOrderTest"] {
    if let Err(error) = run_test(BoundedStashDriver::default(), named_run(run)) {
      panic!("{run}: {error}");
    }
  }
  run_mbt_with_step(
    "bounded_stash_matches_quint_spec",
    SPEC,
    "replayStep",
    SEED,
    500,
    40,
    BoundedStashDriver::default(),
  );
}

type Mutant = TraceMutant<'static, BoundedStashState>;

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bounded_stash_rejects_each_mutant() {
  assert_all_rejected([
    rejected_as_named(
      "stash-capacity-off-by-one",
      BoundedStashDriver::default(),
      Some("StashNext"),
      |model, rust| model.stashed == [0, 1, 2, 3] && rust.stashed == [0, 1, 2] && rust.handled == [3],
      |driver| run_test(driver, named_run("bugOffByOneCapacityTest")),
    ),
    rejected_as_named(
      "stop-drops-stash",
      BoundedStashDriver::default(),
      Some("Stop"),
      |model, rust| model.stopped && rust.stopped && model.dead.is_empty() && rust.dead == [0, 1],
      |driver| run_test(driver, named_run("bugStopDropsStashTest")),
    ),
  ]);

  assert_rejects_run_mutants(
    SPEC,
    SEED,
    &[RunMutant {
      name: "overflow-loses-terminated-registration",
      from: "action unstashAll = unstashAllWith(\"oldest\", true)",
      to: "action unstashAll = unstashAllBugLosesTerminated",
      run: TERMINATED_RUN,
      at: "ResendTerminated",
      differs: |model, rust: &BoundedStashState| model.resent_receives == 0 && rust.resent_receives == 1,
    }],
    BoundedStashDriver::default,
  );
  assert_rejects_mutants(
    "bounded_stash_matches_quint_spec",
    SPEC,
    None,
    (SEED, 500, 40),
    &[
      // unstashAll drops the newest stashed messages on overflow.
      Mutant {
        name: "unstash-drops-newest",
        from: "action unstashAll = unstashAllWith(\"oldest\", true)",
        to: "action unstashAll = unstashAllBugNewest",
        differs: |model, rust| model.dead != rust.dead,
      },
      // stop drops the newest stashed messages on overflow.
      Mutant {
        name: "stop-drops-newest",
        from: "action stop = stopWith(\"oldest\")",
        to: "action stop = stopWith(\"newest\")",
        differs: |model, rust| model.dead != rust.dead,
      },
    ],
    BoundedStashDriver::default,
  );
}
