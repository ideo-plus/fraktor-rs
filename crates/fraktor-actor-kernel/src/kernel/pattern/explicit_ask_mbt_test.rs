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

//! Replays the runs of `specs/explicit_ask.qnt` against the real explicit ask
//! (`ask_with_reply_to`) of an actor reference and of a selection (#1776).

use alloc::format;
use alloc::string::ToString;
use alloc::vec::Vec;
use core::any::type_name;
use core::fmt;
use core::result::Result as ActorResult;
use core::time::Duration;
use std::env;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::thread;

use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, ActorSelection, DeadLetter, IllegalStateException, Props, Status};
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::pattern::{AskError, AskFuture, NonPositiveAskTimeoutError};
use crate::kernel::routing::AskTimeoutException;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_rejects_run_mutants, ChannelBoundary, RunMutant};
use crate::kernel::timing::timeout::Timeout;

const SPEC: &str = "../../crates/fraktor-actor/specs/explicit_ask.qnt";
const SEED: &str = "0x1776";
const RUNS: [&str; 13] = [
  "refRepliedTest",
  "selectionRepliedTest",
  "lateReplyGoesToDeadLettersTest",
  "statusFailureFailsTest",
  "stoppedRecipientGetsTheQuestionForDeadLettersTest",
  "zeroTimeoutBuildsForDeadLettersTest",
  "selectionZeroBuildsForDeadLettersTest",
  "expiryNamesTheBuiltQuestionTest",
  "reentrantReplyCompletesBeforeTheQuestionTest",
  "reentrantReplyAfterTheDeadlineTimesOutTest",
  "slowFactoryTimesOutUnnamedTest",
  "panickingFactoryClosesTheAddressTest",
  "selectionAfterTerminationSkipsTheFactoryTest",
];
/// Long enough that no step before `Expire` reaches the deadline on a slow
/// runner: the ask's deadline is read on the host's real wait clock.
const POSITIVE: Duration = Duration::from_secs(3);
/// The timeout of the ask whose factory outlives it: the factory waits
/// three times as long before it replies.
const LATE: Duration = Duration::from_millis(50);
const REPLY: &str = "reply";
const EARLY: &str = "early";
const REFUSED: &str = "refused by the recipient";

/// Scales `duration` by `FRAKTOR_TEST_TIME_FACTOR`, as CI slows the runner's
/// clock down.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|text| text.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .unwrap_or(1.0);
  duration.mul_f64(factor)
}

/// The question, carrying the address the answer goes to.
struct Request {
  reply_to: ActorRef,
}

/// What the recipient saw: the questions it received and the address the
/// last one carried.
#[derive(Default)]
struct Received {
  questions: usize,
  reply_to: Option<ActorRef>,
}

struct Recipient(Arc<Mutex<Received>>);

impl Actor for Recipient {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> ActorResult<(), ActorError> {
    if let Some(request) = message.downcast_ref::<Request>() {
      let mut received = self.0.lock();
      received.questions += 1;
      received.reply_to = Some(request.reply_to.clone());
    };
    Ok(())
  }
}

/// What the factories saw: how often one ran and the path of the address it
/// was given. The path only, so the fixture does not keep the address alive.
#[derive(Default)]
struct Built {
  calls: usize,
  path: Option<ActorPath>,
}

struct Fixture {
  system: ActorSystem,
  recipient: ActorRef,
  received: Arc<Mutex<Received>>,
  built: Arc<Mutex<Built>>,
  dead_letters: Arc<Mutex<usize>>,
  future: Option<AskFuture>,
  selection: Option<ActorSelection>,
  panicked: bool,
  /// The timeout of the last ask.
  timeout: Duration,
  /// The address a panicking factory kept before it panicked.
  kept: Arc<Mutex<Option<ActorRef>>>,
}

impl Fixture {
  fn start() -> Result<Self> {
    let mut system = ActorSystem::new("ExplicitAskMBT", Arc::new(ChannelBoundary::new()));
    let dead_letters = Arc::new(Mutex::new(0));
    let counted = dead_letters.clone();
    let listener = system.function_ref("dead-letters", move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        if letter.message().downcast_ref::<Request>().is_some() || letter.message().downcast_ref() == Some(&REPLY) {
          *counted.lock() += 1;
        }
      }
    });
    if !system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()) {
      return Err(IllegalStateException::new("the dead letter listener was not subscribed".into()).into());
    }
    let received = Arc::new(Mutex::new(Received::default()));
    let recipient = system.actor_of({
      let received = received.clone();
      Props::new(move || Recipient(received.clone()))
    });
    system.run_until_idle();
    Ok(Self {
      system,
      recipient,
      received,
      built: Arc::new(Mutex::new(Built::default())),
      dead_letters,
      future: None,
      selection: None,
      panicked: false,
      timeout: POSITIVE,
      kept: Arc::new(Mutex::new(None)),
    })
  }

  fn factory(&self) -> impl FnOnce(ActorRef) -> Request {
    let built = self.built.clone();
    move |reply_to| {
      let mut seen = built.lock();
      seen.calls += 1;
      seen.path = Some(reply_to.path());
      drop(seen);
      Request { reply_to }
    }
  }

  fn step(&mut self, action: &str) -> Result {
    match action {
      | "Stop" => self.system.stop(&self.recipient),
      | "TerminateSystem" => {
        let terminated = self.system.terminate();
        self.system.run_until_idle();
        if !terminated.try_await_result(POSITIVE).is_ok_and(|result| result.is_ok()) {
          return Err(IllegalStateException::new("the system did not terminate cleanly".into()).into());
        }
      },
      | "AskZero" => self.ask(Duration::ZERO),
      | "AskPositive" => self.ask(POSITIVE),
      | "AskReentrant" => {
        let factory = self.factory();
        let future = self.recipient.ask_with_reply_to(
          move |reply_to: ActorRef| {
            reply_to.tell(EARLY, reply_to.clone());
            factory(reply_to)
          },
          Timeout::new(POSITIVE),
        );
        self.future = Some(future);
      },
      | "AskReentrantLate" => {
        let factory = self.factory();
        let timeout = dilated(LATE);
        let future = self.recipient.ask_with_reply_to(
          move |reply_to: ActorRef| {
            thread::sleep(timeout * 3);
            reply_to.tell(EARLY, reply_to.clone());
            factory(reply_to)
          },
          Timeout::new(timeout),
        );
        self.timeout = timeout;
        self.future = Some(future);
      },
      | "AskSlowFactory" => {
        let factory = self.factory();
        let timeout = dilated(LATE);
        let future = self.recipient.ask_with_reply_to(
          move |reply_to: ActorRef| {
            thread::sleep(timeout * 3);
            factory(reply_to)
          },
          Timeout::new(timeout),
        );
        self.timeout = timeout;
        self.future = Some(future);
      },
      | "AskPanicking" => {
        let built = self.built.clone();
        let kept = self.kept.clone();
        let recipient = self.recipient.clone();
        let result = catch_unwind(AssertUnwindSafe(move || {
          recipient.ask_with_reply_to(
            move |reply_to: ActorRef| -> Request {
              let mut seen = built.lock();
              seen.calls += 1;
              seen.path = Some(reply_to.path());
              drop(seen);
              *kept.lock() = Some(reply_to);
              panic!("the factory fails")
            },
            Timeout::new(POSITIVE),
          )
        }));
        if result.is_ok() {
          return Err(IllegalStateException::new("the panicking factory returned".into()).into());
        }
        self.panicked = true;
      },
      | "SelectZero" => self.select(Duration::ZERO),
      | "SelectPositive" => self.select(POSITIVE),
      | "Reply" => self.reply_to()?.tell(REPLY, self.recipient.clone()),
      | "ReplyFailure" => {
        self.reply_to()?.tell(Status::failure(AskTimeoutException::new(REFUSED)), self.recipient.clone());
      },
      | "Expire" => {
        let future = self.future.as_ref().ok_or_else(|| IllegalStateException::new("nothing was asked".into()))?;
        drop(future.try_await_result(POSITIVE * 3));
      },
      | other => return Err(IllegalStateException::new(format!("unexpected explicit ask action {other}")).into()),
    }
    self.system.run_until_idle();
    Ok(())
  }

  fn ask(&mut self, timeout: Duration) {
    self.timeout = timeout;
    self.future = Some(self.recipient.ask_with_reply_to(self.factory(), Timeout::new(timeout)));
  }

  fn select(&mut self, timeout: Duration) {
    self.timeout = timeout;
    let selection = self.system.actor_selection(&self.recipient.path());
    self.future = Some(selection.ask_with_reply_to(self.factory(), Timeout::new(timeout)));
    self.selection = Some(selection);
  }

  fn reply_to(&self) -> Result<ActorRef> {
    let reply_to = self.received.lock().reply_to.clone();
    Ok(reply_to.ok_or_else(|| IllegalStateException::new("the question carried no address".into()))?)
  }

  fn built_for(&self) -> Result<BuiltFor> {
    let Some(path) = self.built.lock().path.clone() else {
      return Ok(BuiltFor::NotBuilt);
    };
    if path == self.system.dead_letters().path() {
      return Ok(BuiltFor::DeadLettersAddress);
    }
    if path.to_string_without_address().contains("/temp/") {
      return Ok(BuiltFor::TempAddress);
    }
    Err(IllegalStateException::new(format!("the factory got an unexpected address {path}")).into())
  }

  fn temp_open(&self) -> Result<bool> {
    if self.built_for()? != BuiltFor::TempAddress {
      return Ok(false);
    }
    let path = self.built.lock().path.clone().ok_or_else(|| IllegalStateException::new("no address".into()))?;
    Ok(self.recipient.actor_tree().and_then(|tree| tree.temp_actor(path.name())).is_some())
  }

  fn outcome(&self) -> Result<Outcome> {
    if self.panicked {
      return Ok(Outcome::FactoryPanicked);
    }
    let Some(future) = &self.future else {
      return Ok(Outcome::NotAsked);
    };
    let asked: &dyn fmt::Display = match &self.selection {
      | Some(selection) => selection,
      | None => &self.recipient,
    };
    let message_type = type_name::<Request>();
    let terminated = AskTimeoutException::recipient_terminated(asked, message_type);
    let timed_out = AskTimeoutException::timed_out(asked, self.timeout, message_type);
    let unnamed = AskTimeoutException::timed_out(asked, self.timeout, "unknown");
    let not_sent = NonPositiveAskTimeoutError::new(asked, message_type);
    let refused = AskTimeoutException::new(REFUSED);
    Ok(match future.try_await_result(Duration::ZERO) {
      | Err(AskError::WaitTimedOut) => Outcome::Pending,
      | Ok(message) if message.downcast_ref::<&str>() == Some(&REPLY) => Outcome::Replied,
      | Ok(message) if message.downcast_ref::<&str>() == Some(&EARLY) => Outcome::RepliedInFactory,
      | Err(AskError::AskTimedOut(cause)) if cause == terminated => Outcome::RecipientTerminated,
      | Err(AskError::AskTimedOut(cause)) if cause == timed_out => Outcome::TimedOut,
      | Err(AskError::AskTimedOut(cause)) if cause == unnamed => Outcome::TimedOutUnnamed,
      | Err(AskError::Failed(cause)) if cause.downcast_ref::<NonPositiveAskTimeoutError>() == Some(&not_sent) => {
        Outcome::NotSent
      },
      | Err(AskError::Failed(cause)) if cause.downcast_ref::<AskTimeoutException>() == Some(&refused) => {
        Outcome::Failed
      },
      | Err(AskError::Failed(cause)) if cause.downcast_ref::<ScheduleError>().is_some() => Outcome::Refused,
      | other => return Err(IllegalStateException::new(format!("unexpected explicit ask result {other:?}")).into()),
    })
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum RecipientKind {
  Live,
  Stopped,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum BuiltFor {
  NotBuilt,
  DeadLettersAddress,
  TempAddress,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  NotAsked,
  Pending,
  Replied,
  RepliedInFactory,
  Failed,
  RecipientTerminated,
  NotSent,
  TimedOut,
  TimedOutUnnamed,
  Refused,
  FactoryPanicked,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ExplicitAskState {
  recipient: RecipientKind,
  system_terminated: bool,
  outcome: Outcome,
  built_for: BuiltFor,
  factory_calls: usize,
  temp_open: bool,
  delivered: usize,
  dead_letters: usize,
}

#[derive(Default)]
struct ExplicitAskDriver(Option<Fixture>);

impl Driver for ExplicitAskDriver {
  type State = ExplicitAskState;

  fn config() -> Config {
    Config { state: &["s"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    if step.action_taken == "InitLive" {
      self.0 = Some(Fixture::start()?);
      return Ok(());
    }
    let fixture = self.0.as_mut().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?;
    fixture.step(&step.action_taken)
  }
}

impl State<ExplicitAskDriver> for ExplicitAskState {
  fn from_driver(driver: &ExplicitAskDriver) -> Result<Self> {
    let fixture = driver.0.as_ref().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?;
    let recipient = if fixture.recipient.is_terminated() { RecipientKind::Stopped } else { RecipientKind::Live };
    let outcome = fixture.outcome()?;
    let built_for = fixture.built_for()?;
    let temp_open = fixture.temp_open()?;
    let factory_calls = fixture.built.lock().calls;
    let delivered = fixture.received.lock().questions;
    let dead_letters = *fixture.dead_letters.lock();
    Ok(Self {
      recipient,
      system_terminated: fixture.system.is_terminated(),
      outcome,
      built_for,
      factory_calls,
      temp_open,
      delivered,
      dead_letters,
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_explicit_ask_follows_the_runs_of_its_spec_mbt() {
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
    if let Err(error) = run_test(ExplicitAskDriver::default(), config) {
      failures.push(format!("{run}: {error:#}"));
    }
  }
  assert!(failures.is_empty(), "the real explicit ask does not follow these runs:\n{}", failures.join("\n"));
}

// Negative controls: each mutant is a broken explicit ask, and the real ask
// rejects the run it changes at the step the defect shows in.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_explicit_ask_rejects_each_mutant_of_its_spec() {
  let outcome: fn(&ExplicitAskState, &ExplicitAskState) -> bool = |model, rust| model.outcome != rust.outcome;
  let built: fn(&ExplicitAskState, &ExplicitAskState) -> bool =
    |model, rust| model.built_for != rust.built_for || model.factory_calls != rust.factory_calls;
  let temp: fn(&ExplicitAskState, &ExplicitAskState) -> bool = |model, rust| model.temp_open != rust.temp_open;
  let delivered: fn(&ExplicitAskState, &ExplicitAskState) -> bool = |model, rust| model.delivered != rust.delivered;
  let mutants: [RunMutant<'_, ExplicitAskState>; 9] = [
    // A zero timeout hands the factory the temporary address.
    RunMutant {
      name: "zero-timeout-builds-for-the-temporary-address",
      from: "deadLetters: r.deadLetters + 1 }\n    else if (not(positive)) { ...builtForDeadLetters(r), outcome: NotSent }",
      to: "deadLetters: r.deadLetters + 1 }\n    else if (not(positive)) { ...started(r), outcome: NotSent, tempOpen: false }",
      run: "zeroTimeoutBuildsForDeadLettersTest",
      at: "AskZero",
      differs: built,
    },
    // A terminated recipient is told without building the question.
    RunMutant {
      name: "terminated-recipient-skips-the-factory",
      from: "if (r.recipient != Live) { ...builtForDeadLetters(r), outcome: RecipientTerminated",
      to: "if (r.recipient != Live) { ...r, outcome: RecipientTerminated",
      run: "stoppedRecipientGetsTheQuestionForDeadLettersTest",
      at: "AskZero",
      differs: built,
    },
    // The timeout is checked before the recipient's termination.
    RunMutant {
      name: "zero-timeout-checked-before-termination",
      from: "if (r.recipient != Live) { ...builtForDeadLetters(r), outcome: RecipientTerminated, deadLetters: r.deadLetters + 1 }\n    else if (not(positive)) { ...builtForDeadLetters(r), outcome: NotSent }",
      to: "if (not(positive)) { ...builtForDeadLetters(r), outcome: NotSent }\n    else if (r.recipient != Live) { ...builtForDeadLetters(r), outcome: RecipientTerminated, deadLetters: r.deadLetters + 1 }",
      run: "stoppedRecipientGetsTheQuestionForDeadLettersTest",
      at: "AskZero",
      differs: outcome,
    },
    // The question is sent before its type is named in the deadline.
    RunMutant {
      name: "question-sent-unnamed",
      from: "factoryCalls: r.factoryCalls + 1, named: true, tempOpen: true",
      to: "factoryCalls: r.factoryCalls + 1, named: false, tempOpen: true",
      run: "expiryNamesTheBuiltQuestionTest",
      at: "Expire",
      differs: outcome,
    },
    // A panicking factory leaves the temporary address registered.
    RunMutant {
      name: "panicking-factory-leaks-the-address",
      from: "{ ...r, outcome: FactoryPanicked, builtFor: TempAddress, factoryCalls: r.factoryCalls + 1 }",
      to: "{ ...r, outcome: FactoryPanicked, builtFor: TempAddress, factoryCalls: r.factoryCalls + 1, tempOpen: true }",
      run: "panickingFactoryClosesTheAddressTest",
      at: "AskPanicking",
      differs: temp,
    },
    // A reply sent from inside the factory drops the question.
    RunMutant {
      name: "reentrant-reply-drops-the-question",
      from: "outcome: RepliedInFactory, tempOpen: false, delivered: r.delivered + 1 }",
      to: "outcome: RepliedInFactory, tempOpen: false }",
      run: "reentrantReplyCompletesBeforeTheQuestionTest",
      at: "AskReentrant",
      differs: delivered,
    },
    // A reply the factory sends after the deadline completes the ask.
    RunMutant {
      name: "late-reply-in-the-factory-succeeds",
      from: "{ ...started(r), outcome: TimedOutUnnamed, tempOpen: false,",
      to: "{ ...started(r), outcome: RepliedInFactory, tempOpen: false,",
      run: "reentrantReplyAfterTheDeadlineTimesOutTest",
      at: "AskReentrantLate",
      differs: outcome,
    },
    // A question built after the deadline still names its type.
    RunMutant {
      name: "slow-factory-names-the-question",
      from: "outcome: TimedOutUnnamed, named: false,",
      to: "outcome: TimedOut, named: true,",
      run: "slowFactoryTimesOutUnnamedTest",
      at: "AskSlowFactory",
      differs: outcome,
    },
    // A selection refused by a stopped scheduler still builds the question.
    RunMutant {
      name: "refused-selection-calls-the-factory",
      from: "else if (r.systemTerminated) { ...r, outcome: Refused }",
      to: "else if (r.systemTerminated) { ...r, outcome: Refused, builtFor: TempAddress, factoryCalls: r.factoryCalls + 1 }",
      run: "selectionAfterTerminationSkipsTheFactoryTest",
      at: "SelectPositive",
      differs: built,
    },
  ];
  assert_rejects_run_mutants(SPEC, SEED, &mutants, ExplicitAskDriver::default);
}
