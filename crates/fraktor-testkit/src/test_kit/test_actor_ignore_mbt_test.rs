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

//! Model-based tests that replay `specs/test_actor_ignore.qnt` traces against
//! a real [`TestActor`] via `quint-connect`.
//!
//! `send` hands the picked number to `TestActor::receive` and `setIgnore`
//! installs the picked filter with `TestActor::set_ignore`, both from the test
//! thread. The `Reentrant` filter holds a weak handle on the same test actor:
//! it sends `ECHO` to it and installs a filter that drops everything, from
//! inside the filter. The compared state is the queue of the test actor, read
//! under its lock without taking anything.
//!
//! The negative control replays a copy of the spec in which a filter installed
//! from inside the filter applies at once instead of from its place in the
//! mailbox, so `ECHO` is dropped.

use std::sync::{Arc, Weak};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{actor_ref::ActorRef, actor_system::ActorSystem, message::Message};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::{Ignore, TestActor};
use crate::{
  test_kit::TestProbe,
  tests::{assert_rejects_mutants, pick, run_mbt, MbtMutant},
};

const SPEC: &str = "specs/test_actor_ignore.qnt";
const SEED: &str = "0x1284";
const SAMPLES: usize = 60;
const STEPS: usize = 20;
const ECHO: i64 = 0;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum FilterTag {
  NoFilter,
  DropEven,
  DropAll,
  Reentrant,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct TestActorIgnoreState {
  queue: Vec<i64>,
}

struct TestActorIgnoreDriver {
  sender: ActorRef,
  actor: Arc<TestActor>,
  // The probe keeps the sender's test actor alive for the whole run.
  _probe: TestProbe,
  _system: ActorSystem,
}

impl Default for TestActorIgnoreDriver {
  fn default() -> Self {
    let mut system = ActorSystem::new("TestActorIgnoreMbt", Arc::new(ChannelBoundary::new()));
    let probe = TestProbe::with_name(&mut system, "sender");
    Self { sender: probe.ref_handle(), actor: Arc::new(TestActor::new()), _probe: probe, _system: system }
  }
}

impl TestActorIgnoreDriver {
  fn filter(&self, filter: FilterTag) -> Ignore {
    match filter {
      | FilterTag::NoFilter => Box::new(|_| false),
      | FilterTag::DropEven => Box::new(|message| message.downcast_ref::<i64>().is_some_and(|m| m % 2 == 0)),
      | FilterTag::DropAll => Box::new(|_| true),
      | FilterTag::Reentrant => reentrant(Arc::downgrade(&self.actor), self.sender.clone()),
    }
  }
}

/// Sends `ECHO` to the same test actor and installs a filter that drops
/// everything, for every message other than `ECHO`, and keeps the message.
fn reentrant(actor: Weak<TestActor>, sender: ActorRef) -> Ignore {
  Box::new(move |message: &Message| {
    if message.downcast_ref::<i64>() == Some(&ECHO) {
      return false;
    }
    if let Some(actor) = actor.upgrade() {
      actor.receive(&sender, Message::new(ECHO));
      actor.set_ignore(Box::new(|_| true));
    }
    false
  })
}

impl State<TestActorIgnoreDriver> for TestActorIgnoreState {
  fn from_driver(driver: &TestActorIgnoreDriver) -> Result<Self> {
    let queue = driver
      .actor
      .lock_queue()
      .messages
      .iter()
      .map(|received| {
        received.downcast_ref::<i64>().copied().ok_or_else(|| std::io::Error::other("a queued message is not a number"))
      })
      .collect::<core::result::Result<Vec<_>, _>>()?;
    Ok(Self { queue })
  }
}

impl Driver for TestActorIgnoreDriver {
  type State = TestActorIgnoreState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => self.actor = Arc::new(TestActor::new()),
      | "send" => self.actor.receive(&self.sender, Message::new(pick::<i64>(step, "m")?)),
      | "setIgnore" => self.actor.set_ignore(self.filter(pick::<FilterTag>(step, "f")?)),
      | other => return Err(std::io::Error::other(format!("unexpected test actor action `{other}`")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn test_actor_ignore_matches_quint_spec() {
  run_mbt("test_actor_ignore_matches_quint_spec", SPEC, SEED, SAMPLES, STEPS, TestActorIgnoreDriver::default())
    .expect("the ignore filter follows the model");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_whose_filter_installs_another_at_once() {
  // A filter installed from inside the filter applies from its place in the
  // mailbox on, as Pekko's `SetIgnore` does (#1284): the first `send` judged
  // by `Reentrant` keeps `ECHO` in Rust, where the mutant drops it.
  assert_rejects_mutants::<TestActorIgnoreDriver>(
    SPEC,
    SEED,
    SAMPLES,
    STEPS,
    &[MbtMutant {
      name: "test_actor_ignore_set_ignore_at_once",
      from: "pure def filterAfter(f: Filter, m: int): Filter = f",
      to: "pure def filterAfter(f: Filter, m: int): Filter = if (f == Reentrant and m != ECHO) DropAll else f",
      at: "send",
      differs: |model, rust| {
        rust.queue.split_last().is_some_and(|(last, kept)| *last == ECHO && kept == model.queue.as_slice())
      },
    }],
  );
}
