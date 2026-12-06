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

//! Replays the runs of `specs/ask_pipe_timeout.qnt` against a real ask with a
//! deadline whose result is piped to two recipients, before and after it
//! replies or expires (#1455).
//!
//! Nothing in the replay waits on the ask before it has read the recipients:
//! a wait expires the ask on the waiting thread, which would hide whether the
//! ask's own deadline fails the recipients piped to it.

use alloc::format;
use alloc::string::ToString;
use alloc::vec::Vec;
use core::time::Duration;
use std::time::Instant;

use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::{IllegalStateException, Status};
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::message::Message;
use crate::kernel::pattern::{AskError, AskFuture};
use crate::kernel::routing::AskTimeoutException;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_rejects_run_mutants, ChannelBoundary, RunMutant};
use crate::kernel::timeout::Timeout;

const SPEC: &str = "../../crates/fraktor-actor/specs/ask_pipe_timeout.qnt";
const SEED: &str = "0x1455";
const RUNS: [&str; 4] = ["pipeThenExpireTest", "expireThenPipeTest", "replyThenExpireTest", "expireThenReplyTest"];
/// Long enough that no step before `Expire` reaches the deadline on a slow
/// runner: the ask's deadline is read on the host's real wait clock.
const TIMEOUT: Duration = Duration::from_secs(2);
/// How long `Expire` waits past the deadline for the deadline timer to send
/// what it sends.
const DELIVERY: Duration = Duration::from_secs(3);

/// The messages one piped recipient got, and whether it was piped to.
#[derive(Default)]
struct Recipient {
  piped: bool,
  received: Arc<Mutex<Vec<Message>>>,
}

impl Recipient {
  fn count(&self, pick: impl Fn(&Message) -> bool) -> usize {
    self.received.lock().iter().filter(|message| pick(message)).count()
  }

  fn observed(&self) -> Result<Piped> {
    let replies = self.count(|message| message.downcast_ref::<&str>() == Some(&"reply"));
    let failures = self.count(is_timed_out_failure);
    let total = self.received.lock().len();
    if replies + failures != total {
      return Err(IllegalStateException::new(format!("unexpected piped messages {:?}", self.received.lock())).into());
    }
    Ok(Piped { piped: self.piped, replies, failures })
  }
}

fn is_timed_out_failure(message: &Message) -> bool {
  message
    .downcast_ref::<Status>()
    .and_then(Status::cause)
    .is_some_and(|cause| cause.downcast_ref::<AskTimeoutException>().is_some())
}

struct Fixture {
  system: ActorSystem,
  replier: Arc<Mutex<Option<ActorRef>>>,
  responder: ActorRef,
  future: AskFuture,
  /// Taken before the ask took its deadline: the deadline is not before
  /// `before_ask + TIMEOUT`.
  before_ask: Instant,
  /// Taken after the ask took its deadline: the deadline is not after
  /// `asked_at + TIMEOUT`.
  asked_at: Instant,
  expired: bool,
  first: Recipient,
  second: Recipient,
}

impl Fixture {
  fn start() -> Self {
    let mut system = ActorSystem::new("AskPipeTimeoutMBT", Arc::new(ChannelBoundary::new()));
    let replier = Arc::new(Mutex::new(None));
    let captured = replier.clone();
    let responder = system.function_ref("responder", move |sender: &ActorRef, _message: Message| {
      *captured.lock() = Some(sender.clone());
    });
    let before_ask = Instant::now();
    let future = responder.ask_with_timeout("question", Timeout::new(TIMEOUT));
    let asked_at = Instant::now();
    system.run_until_idle();
    Self {
      system,
      replier,
      responder,
      future,
      before_ask,
      asked_at,
      expired: false,
      first: Recipient::default(),
      second: Recipient::default(),
    }
  }

  /// Fails the replay, naming its premise, when a step that the run puts
  /// before `Expire` may have run after the ask's deadline: the replay then
  /// says nothing about the ask.
  fn before_the_deadline(&self, action: &str) -> Result {
    if self.expired || Instant::now() < self.before_ask + TIMEOUT {
      return Ok(());
    }
    Err(
      IllegalStateException::new(format!(
        "the replay's premise broke: {action} ran {:?} after the ask, not within its timeout {TIMEOUT:?}",
        self.before_ask.elapsed()
      ))
      .into(),
    )
  }

  fn pipe(&mut self, second: bool) {
    let recipient = if second { &mut self.second } else { &mut self.first };
    let received = recipient.received.clone();
    let name = if second { "second" } else { "first" };
    let target =
      self.system.function_ref(name, move |_sender: &ActorRef, message: Message| received.lock().push(message));
    recipient.piped = true;
    self.future.pipe_to(target);
  }

  /// Lets the deadline pass and waits until each recipient piped to while the
  /// ask was pending has got a message, or `DELIVERY` has passed.
  fn expire(&mut self) {
    self.expired = true;
    let deadline = self.asked_at + TIMEOUT;
    let now = Instant::now();
    if now < deadline {
      std::thread::sleep(deadline - now);
    }
    let until = Instant::now() + DELIVERY;
    let waiting = |recipient: &Recipient| recipient.piped && recipient.received.lock().is_empty();
    while (waiting(&self.first) || waiting(&self.second)) && Instant::now() < until {
      self.system.run_until_idle();
      std::thread::sleep(Duration::from_millis(5));
    }
  }

  fn step(&mut self, action: &str) -> Result {
    if action != "Expire" {
      self.before_the_deadline(action)?;
    }
    match action {
      | "PipeFirst" => self.pipe(false),
      | "PipeSecond" => self.pipe(true),
      | "Reply" => {
        let replier = self.replier.lock().clone();
        let replier = replier.ok_or_else(|| IllegalStateException::new("the question has no sender".into()))?;
        replier.tell("reply", self.responder.clone());
      },
      | "Expire" => self.expire(),
      | other => return Err(IllegalStateException::new(format!("unexpected ask action {other}")).into()),
    }
    self.system.run_until_idle();
    self.before_the_deadline(action)
  }

  fn outcome(&self) -> Result<Outcome> {
    Ok(match self.future.try_await_result(Duration::ZERO) {
      | Err(AskError::WaitTimedOut) => Outcome::Pending,
      | Ok(message) if message.downcast_ref::<&str>() == Some(&"reply") => Outcome::Replied,
      | Err(AskError::AskTimedOut(_)) => Outcome::TimedOut,
      | other => return Err(IllegalStateException::new(format!("unexpected ask result {other:?}")).into()),
    })
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  Pending,
  Replied,
  TimedOut,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Piped {
  piped: bool,
  replies: usize,
  failures: usize,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct PipeState {
  outcome: Outcome,
  first: Piped,
  second: Piped,
}

#[derive(Default)]
struct PipeDriver(Option<Fixture>);

impl Driver for PipeDriver {
  type State = PipeState;

  fn config() -> Config {
    Config { state: &["s"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    if step.action_taken == "Start" {
      self.0 = Some(Fixture::start());
      return Ok(());
    }
    self.0.as_mut().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?.step(&step.action_taken)
  }
}

impl State<PipeDriver> for PipeState {
  fn from_driver(driver: &PipeDriver) -> Result<Self> {
    let fixture = driver.0.as_ref().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?;
    // The recipients first: reading the ask's result expires it here.
    let first = fixture.first.observed()?;
    let second = fixture.second.observed()?;
    Ok(Self { outcome: fixture.outcome()?, first, second })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_ask_pipes_its_reply_or_its_expiry_once_mbt() {
  let mut failures = Vec::new();
  for run in RUNS {
    let config = TestRunner {
      test_name: run.to_string(),
      gen_config: TestConfig {
        spec: SPEC.to_string(),
        main: None,
        test: run.to_string(),
        max_samples: Some(1),
        seed: SEED.to_string(),
      },
    };
    if let Err(error) = run_test(PipeDriver::default(), config) {
      failures.push(format!("{run}: {error:#}"));
    }
  }
  assert!(failures.is_empty(), "the real ask does not follow these runs:\n{}", failures.join("\n"));
}

// Negative controls (#853): each mutant breaks one rule of the model, and the
// real ask rejects the run it changes, at the first state that differs and on
// what the rule decides (#979). The first two are the ask before #1455.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_ask_rejects_each_mutant_of_its_pipe() {
  let failures: fn(&PipeState, &PipeState) -> bool =
    |model, rust| (model.first.failures, model.second.failures) != (rust.first.failures, rust.second.failures);
  let replies: fn(&PipeState, &PipeState) -> bool =
    |model, rust| (model.first.replies, model.second.replies) != (rust.first.replies, rust.second.replies);
  let mutants: [RunMutant<'_, PipeState>; 4] = [
    // #1455: the expiry drops the recipients piped to before it.
    RunMutant {
      name: "expiry-drops-the-piped",
      from: "else if (outcome == TimedOut) { ...p, failures: p.failures + 1 }\n    else p",
      to: "else p",
      run: "pipeThenExpireTest",
      at: "Expire",
      differs: failures,
    },
    // #1455: a pipe after the expiry sends nothing.
    RunMutant {
      name: "pipe-after-expiry-silent",
      from: "else deliver({ ...p, piped: true }, outcome)",
      to: "else if (outcome == TimedOut) { ...p, piped: true }\n    else deliver({ ...p, piped: true }, outcome)",
      run: "expireThenPipeTest",
      at: "PipeFirst",
      differs: failures,
    },
    // A reply after the expiry is piped too.
    RunMutant {
      name: "reply-after-expiry-piped",
      from: "if (r.outcome != Pending) r",
      to: "if (r.outcome != Pending and outcome == TimedOut) r\n    else if (r.outcome != Pending) { ...r, first: if (r.first.piped) deliver(r.first, outcome) else r.first }",
      run: "expireThenReplyTest",
      at: "Reply",
      differs: replies,
    },
    // The deadline after a reply pipes a failure too.
    RunMutant {
      name: "expiry-after-reply-piped",
      from: "action expire: bool = all { s.outcome != TimedOut, transition(complete(s, TimedOut), Expire) }",
      to: "action expire: bool = all { s.outcome != TimedOut, transition(if (s.outcome == Replied) { ...s, first: deliver(s.first, TimedOut) } else complete(s, TimedOut), Expire) }",
      run: "replyThenExpireTest",
      at: "Expire",
      differs: failures,
    },
  ];
  assert_rejects_run_mutants(SPEC, SEED, &mutants, PipeDriver::default);
}
