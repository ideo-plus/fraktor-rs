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

//! Model-based tests that replay `specs/receive_while.qnt` traces against a
//! real [`TestKit::receive_while`] via `quint-connect`.
//!
//! One trace is one call. The call cannot be stopped in the middle, so the
//! replay decides what the call sees before it runs: a message reaches the test
//! actor when the model's call takes it (`takeAccepted`) or puts it back
//! (`putBackRejected`), and every other message that arrives before the call
//! ends reaches it after the call, as if it had arrived after the wait timed
//! out. The call itself runs at the action that ends it in the model
//! (`limitReached`, `putBackRejected`, `timeOutMax`, `timeOutIdle`), with the
//! model's limit, a short `max` (and `idle` when bounded), and a pick that
//! accepts even messages. Before the call there is
//! `last` from before (`init` makes the kit receive `previous` when it is a
//! message), and after it every message that arrives reaches the test actor at
//! once.
//!
//! Before the call ends there is nothing of it to observe, so the compared
//! state is `done` alone. Once it has ended: `picked` (what the call
//! returned), `last` (the kit's last message right after the call, `-1` for
//! none), and `queue` (what the test actor holds, read by receiving it).
//!
//! The negative control replays a copy of the spec whose call takes one
//! message more than its limit.

use std::{sync::Arc, time::Duration};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::message::Message;
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::TestKit;
use crate::{
  test_kit::ReceiveWhile,
  tests::{assert_rejected_as_named, pick, run_mbt, Mutant},
};

use core::mem;
use std::io;
const SPEC: &str = "specs/receive_while.qnt";
const SEED: &str = "0x5ec";
const SAMPLES: usize = 60;
const STEPS: usize = 12;
const WAIT: Duration = Duration::from_millis(20);

#[derive(Debug, Eq, Deserialize)]
struct ReceiveWhileState {
  done: bool,
  picked: Vec<i64>,
  last: i64,
  queue: Vec<i64>,
}

impl PartialEq for ReceiveWhileState {
  fn eq(&self, other: &Self) -> bool {
    self.done == other.done
      && (!self.done || (self.picked == other.picked && self.last == other.last && self.queue == other.queue))
  }
}

fn even(message: &Message) -> Option<i64> {
  message.downcast_ref::<i64>().copied().filter(|value| value % 2 == 0)
}

struct Call {
  kit: TestKit,
  limit: Option<usize>,
  idle: bool,
  /// Messages that arrived and have not reached the test actor.
  waiting: Vec<i64>,
  /// What the call returned and the last message right after it, once it
  /// has ended.
  ended: Option<(Vec<i64>, i64)>,
  /// What the test actor holds after the call, in order.
  queue: Vec<i64>,
}

impl Call {
  fn new(first: i64, second: i64, previous: i64, limit: i64, idle: bool) -> Result<Self> {
    let mut kit = TestKit::new(ActorSystem::new("ReceiveWhileMbt", Arc::new(ChannelBoundary::new())));
    if previous >= 0 {
      kit.test_actor().tell(previous, kit.test_actor());
      let received = kit.expect_msg_type::<i64>();
      if received != previous {
        return Err(io::Error::other(format!("the kit received {received}, not {previous}")).into());
      }
    }
    let limit = if limit < 0 { None } else { Some(usize::try_from(limit)?) };
    Ok(Self { kit, limit, idle, waiting: vec![first, second], ended: None, queue: Vec::new() })
  }

  fn deliver_next(&mut self) -> Result {
    if self.waiting.is_empty() {
      return Err(io::Error::other("no message is waiting").into());
    }
    let message = self.waiting.remove(0);
    self.kit.test_actor().tell(message, self.kit.test_actor());
    Ok(())
  }

  fn end(&mut self) {
    let mut limits = ReceiveWhile::new().max(WAIT);
    if self.idle {
      limits = limits.idle(WAIT);
    }
    if let Some(limit) = self.limit {
      limits = limits.messages(limit);
    }
    let picked = self.kit.receive_while(limits, even);
    let last = self.kit.last_message().and_then(|last| last.downcast_ref::<i64>().copied()).unwrap_or(-1);
    self.ended = Some((picked, last));
    for message in mem::take(&mut self.waiting) {
      self.kit.test_actor().tell(message, self.kit.test_actor());
    }
    self.drain();
  }

  fn arrive(&mut self, message: i64) {
    if self.ended.is_none() {
      self.waiting.push(message);
    } else {
      self.kit.test_actor().tell(message, self.kit.test_actor());
      self.drain();
    }
  }

  fn drain(&mut self) {
    let held = self.kit.receive_while(ReceiveWhile::new().max(WAIT), |message| message.downcast_ref::<i64>().copied());
    self.queue.extend(held);
  }
}

#[derive(Default)]
struct ReceiveWhileDriver {
  call: Option<Call>,
}

impl ReceiveWhileDriver {
  fn call(&mut self) -> Result<&mut Call> {
    self.call.as_mut().ok_or_else(|| io::Error::other("no call before init").into())
  }
}

impl State<ReceiveWhileDriver> for ReceiveWhileState {
  fn from_driver(driver: &ReceiveWhileDriver) -> Result<Self> {
    let call = driver.call.as_ref().ok_or_else(|| io::Error::other("no call before init"))?;
    let (picked, last) = call.ended.clone().unwrap_or_default();
    Ok(Self { done: call.ended.is_some(), picked, last, queue: call.queue.clone() })
  }
}

impl Driver for ReceiveWhileDriver {
  type State = ReceiveWhileState;

  fn step(&mut self, step: &Step) -> Result {
    // Only the initial state picks `l`. When a trace ends in a deadlock,
    // quint 0.32 names that state after the step action instead of `init`.
    if step.nondet_picks.get("l").is_some() {
      self.call = None;
      self.call = Some(Call::new(
        pick(step, "first")?,
        pick(step, "second")?,
        pick(step, "previous")?,
        pick(step, "l")?,
        pick::<i64>(step, "idleB")? >= 0,
      )?);
      return Ok(());
    }
    match step.action_taken.as_str() {
      | "arrive" => {
        let message = pick(step, "m")?;
        self.call()?.arrive(message);
      },
      | "tick" => {},
      | "takeAccepted" => self.call()?.deliver_next()?,
      | "putBackRejected" => {
        let call = self.call()?;
        call.deliver_next()?;
        call.end();
      },
      | "limitReached" | "timeOutMax" | "timeOutIdle" => self.call()?.end(),
      | other => return Err(io::Error::other(format!("unexpected receive_while action `{other}`")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_while_matches_quint_spec() {
  run_mbt("receive_while_matches_quint_spec", SPEC, SEED, SAMPLES, STEPS, ReceiveWhileDriver::default())
    .expect("receive_while follows the model");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_take_one_message_past_the_limit() {
  let mutant = Mutant::new(
    "past_limit",
    SPEC,
    "def underLimit: bool = limit < 0 or picked.length() < limit",
    "def underLimit: bool = limit < 0 or picked.length() <= limit",
  );
  // The real call stops at its limit: it ends there, picks no message past
  // it, and keeps the last message it saw (#979).
  assert_rejected_as_named(
    "receive_while_past_limit",
    ReceiveWhileDriver::default(),
    |model, rust| (model.done, &model.picked, model.last) != (rust.done, &rust.picked, rust.last),
    |observed| run_mbt("receive_while_past_limit", mutant.spec(), SEED, SAMPLES, STEPS, observed),
  );
}
