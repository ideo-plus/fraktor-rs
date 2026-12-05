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
use core::sync::atomic::{AtomicU8, Ordering};

use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::{death_watch_executor, Actor, ActorContext, ActorRef, EventStreamBus, Executor, Message, Props};
use crate::kernel::{
  actor::{
    dispatch_settings::{DispatchSettings, MailboxDefinition},
    DeadLetter,
  },
  sync::Arc,
  tests::{assert_rejects_mutants, run_mbt, TraceMutant},
};

const STASH_CAP: usize = 3;
const MAILBOX_CAP: usize = 3;
const MODE_HANDLE: u8 = 0;
const MODE_STASH: u8 = 1;

struct ControlledStasher {
  mode: Arc<AtomicU8>,
  handled: Arc<spin::Mutex<Vec<i64>>>,
}

impl Actor for ControlledStasher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    match self.mode.load(Ordering::SeqCst) {
      | MODE_STASH => {
        context.try_stash().expect("quint spec guards stashed.length() < StashCap");
      },
      | MODE_HANDLE => {
        let id = *message.downcast_ref::<i64>().expect("bounded_stash messages are i64 ids");
        self.handled.lock().push(id);
      },
      | other => panic!("unexpected stash actor mode `{other}`"),
    }
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) {
    context.unstash_all();
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct BoundedStashState {
  stashed: Vec<i64>,
  dead: Vec<i64>,
  handled: Vec<i64>,
  #[serde(rename = "nextId")]
  next_id: i64,
  stopped: bool,
}

struct BoundedStashDriver {
  executor: Executor,
  _dead_letter_bus: EventStreamBus,
  actor: ActorRef,
  sender: ActorRef,
  mode: Arc<AtomicU8>,
  handled: Arc<spin::Mutex<Vec<i64>>>,
  dead: Arc<spin::Mutex<Vec<i64>>>,
  next_id: i64,
  stopped: bool,
}

impl BoundedStashDriver {
  fn reset(&mut self) {
    let executor = death_watch_executor();
    let mut settings = DispatchSettings::new();
    settings.define_dispatcher("bounded3", MailboxDefinition::bounded(MAILBOX_CAP, STASH_CAP));
    executor.set_dispatch_settings(settings);

    let dead_letter_bus = EventStreamBus::new();
    executor.set_dead_letter_bus(dead_letter_bus.downgrade());
    let dead = Arc::new(spin::Mutex::new(Vec::new()));
    let dead_inbox = Arc::clone(&dead);
    let collector = executor.function_ref("mbtBoundedStashDeadLetters", move |_: &ActorRef, message: Message| {
      if let Some(dl) = message.downcast_ref::<DeadLetter>() {
        if let Some(id) = dl.message().downcast_ref::<i64>() {
          dead_inbox.lock().push(*id);
        }
      }
    });
    dead_letter_bus
      .subscribe(Some(collector), crate::kernel::event::EventClass::of::<DeadLetter>())
      .expect("subscribe dead letters");

    let mode = Arc::new(AtomicU8::new(MODE_HANDLE));
    let handled = Arc::new(spin::Mutex::new(Vec::new()));
    let actor = executor
      .try_spawn_user(
        Props::new({
          let mode = Arc::clone(&mode);
          let handled = Arc::clone(&handled);
          move || ControlledStasher { mode: Arc::clone(&mode), handled: Arc::clone(&handled) }
        })
        .with_dispatcher("bounded3"),
        None,
      )
      .expect("spawn bounded stash actor");
    let sender = executor.try_spawn_user(Props::new(|| super::Guardian), None).expect("spawn sender");
    // Process initial SystemMessage::Create so the actor is live before step 1.
    executor.run_until_idle();

    self.executor = executor;
    self._dead_letter_bus = dead_letter_bus;
    self.actor = actor;
    self.sender = sender;
    self.mode = mode;
    self.handled = handled;
    self.dead = dead;
    self.next_id = 0;
    self.stopped = false;
  }

  fn stashed_ids(&self) -> Vec<i64> {
    self
      .executor
      .mailbox_of(&self.actor)
      .and_then(|mailbox| {
        mailbox.with_cell(|cell| {
          cell
            .stash()
            .iter()
            .map(|(_, envelope)| *envelope.message().downcast_ref::<i64>().expect("stashed i64"))
            .collect()
        })
      })
      .unwrap_or_default()
  }

  fn is_stopped(&self) -> bool {
    self.executor.mailbox_of(&self.actor).is_none_or(|mailbox| mailbox.is_closed())
  }

  fn queued_len(&self) -> usize {
    self.executor.mailbox_of(&self.actor).map_or(0, |mailbox| mailbox.number_of_messages())
  }
}

impl Default for BoundedStashDriver {
  fn default() -> Self {
    let executor = death_watch_executor();
    let dead_letter_bus = EventStreamBus::new();
    let actor = executor.try_spawn_user(Props::new(|| super::Guardian), None).expect("placeholder actor");
    let sender = actor.clone();
    let mut driver = Self {
      executor,
      _dead_letter_bus: dead_letter_bus,
      actor,
      sender,
      mode: Arc::new(AtomicU8::new(MODE_HANDLE)),
      handled: Arc::new(spin::Mutex::new(Vec::new())),
      dead: Arc::new(spin::Mutex::new(Vec::new())),
      next_id: 0,
      stopped: false,
    };
    driver.reset();
    driver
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
      .ok_or_else(|| std::io::Error::other("message accounting underflow"))?;
    let actual_queued = driver.queued_len();
    if actual_queued != expected_queued {
      return Err(
        std::io::Error::other(format!("mailbox length mismatch: actual={actual_queued}, expected={expected_queued}"))
          .into(),
      );
    }
    Ok(Self { stashed, dead, handled, next_id: driver.next_id, stopped })
  }
}

impl Driver for BoundedStashDriver {
  type State = BoundedStashState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => {
        self.reset();
      },
      | "tell" => {
        self.actor.send_message(Message::new(self.next_id), self.sender.clone());
        self.next_id += 1;
      },
      | "stashNext" => {
        self.mode.store(MODE_STASH, Ordering::SeqCst);
        let ran = self.executor.run_one();
        if !ran {
          return Err(std::io::Error::other("stashNext expected one queued message to run").into());
        }
      },
      | "unstashAll" => {
        let mut death_watch = crate::kernel::executor::DeathWatch::new();
        self.executor.unstash_all(&self.actor, &mut death_watch);
      },
      | "handleOne" => {
        self.mode.store(MODE_HANDLE, Ordering::SeqCst);
        let ran = self.executor.run_one();
        if !ran {
          return Err(std::io::Error::other("handleOne expected one queued message to run").into());
        }
      },
      | "stop" => {
        self.executor.stop(&self.actor);
        self.executor.run_until_idle();
        self.stopped = true;
      },
      | action => {
        return Err(std::io::Error::other(format!("unexpected action `{action}`")).into());
      },
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bounded_stash_matches_quint_spec() {
  run_mbt(
    "bounded_stash_matches_quint_spec",
    "../../crates/fraktor-actor/specs/bounded_stash.qnt",
    None,
    "0x12345",
    500,
    40,
    BoundedStashDriver::default(),
  );
}

type Mutant = TraceMutant<'static, BoundedStashState>;

// Negative controls (#739): each mutant takes one of the mistakes the spec
// names, and the real stash rejects its traces. The off-by-one of the stash's
// capacity (`stashNextBugOffByOne`) is not among them: within these bounds no
// trace stashes a fourth message, so its traces stay those of the spec.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bounded_stash_rejects_each_mutant() {
  assert_rejects_mutants(
    "bounded_stash_matches_quint_spec",
    "../../crates/fraktor-actor/specs/bounded_stash.qnt",
    None,
    ("0x12345", 500, 40),
    &[
      // unstashAll drops the newest stashed messages on overflow.
      Mutant {
        name: "unstash-drops-newest",
        from: "action unstashAll = unstashAllWith(\"oldest\")",
        to: "action unstashAll = unstashAllWith(\"newest\")",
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
