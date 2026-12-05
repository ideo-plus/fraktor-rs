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

use core::time::Duration;
use std::{io, sync::Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::ResolveOneFuture;
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::pattern::{AskError, AskFuture};
use fraktor_actor_kernel::kernel::timeout::Timeout;
use fraktor_actor_port::Clock;
use fraktor_testkit::{test_actors::echo_actor_props, test_kit::TestProbe};
use quint_connect::{quint_test, Config, Driver, Result, State, Step};
use serde::{de::DeserializeOwned, Deserialize};

struct FixedClock(Duration);

impl Clock for FixedClock {
  fn monotonic(&self) -> Duration {
    self.0
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum AskResult {
  NoAsk,
  AwaitingReply,
  WaitLimit,
  DeadlineExpired,
  Reply(String),
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum ResolveResult {
  NoResolve,
  IdentifyQueued,
  WaitLimitWithIdentifyQueued,
  IdentifiedTarget,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  timed: AskResult,
  untimed: AskResult,
  distinct_senders: bool,
  resolution: ResolveResult,
}

struct PendingAsk {
  future: AskFuture,
  sender: ActorRef,
  observed: AskResult,
}

impl PendingAsk {
  fn poll(&mut self) -> Result {
    self.observed = match self.future.try_await_result(Duration::ZERO) {
      | Ok(reply) => AskResult::Reply(reply.downcast_ref::<String>().expect("expected reply payload").clone()),
      | Err(AskError::WaitTimedOut) => {
        assert!(!self.future.is_completed(), "an exhausted caller wait must leave the ask pending");
        AskResult::WaitLimit
      },
      | Err(AskError::AskTimedOut) => AskResult::DeadlineExpired,
      | Err(error) => return Err(io::Error::other(format!("unexpected ask error {error:?}")).into()),
    };
    Ok(())
  }

  fn reply(&mut self, probe: &TestProbe, message: String) -> Result {
    probe.send(&self.sender, message);
    self.poll()
  }
}

struct SelectionAskDriver {
  system: ActorSystem,
  probe: TestProbe,
  target: ActorRef,
  timed: Option<PendingAsk>,
  untimed: Option<PendingAsk>,
  identify: Option<ResolveOneFuture>,
  resolution: ResolveResult,
}

impl SelectionAskDriver {
  fn new() -> Self {
    let mut system = ActorSystem::new("SelectionAskModel", Arc::new(ChannelBoundary::new()));
    let probe = TestProbe::new(&mut system);
    let target = system.actor_of_named(echo_actor_props(), "identify-target").expect("spawn identify target");
    Self { system, probe, target, timed: None, untimed: None, identify: None, resolution: ResolveResult::NoResolve }
  }

  fn set_clock(&self, seconds: u64) {
    self.system.set_clock(Arc::new(FixedClock(Duration::from_secs(seconds))));
  }

  fn start_ask(&mut self, question: &'static str, timeout: Option<Timeout>) -> PendingAsk {
    let selection = self.system.actor_selection(&self.probe.ref_handle().path());
    let future = match timeout {
      | Some(timeout) => selection.ask_with_timeout(question, timeout),
      | None => selection.ask(question),
    };
    self.probe.expect_msg(&question);
    let sender = self.probe.last_message().sender().clone();
    assert!(!future.is_completed(), "the target is holding its reply");
    PendingAsk { future, sender, observed: AskResult::AwaitingReply }
  }

  fn start_resolve(&mut self, timeout: Timeout) {
    let future = self.system.actor_selection(&self.target.path()).resolve_one(timeout);
    assert!(!future.is_completed(), "Identify must start queued");
    self.identify = Some(future);
    self.resolution = ResolveResult::IdentifyQueued;
  }

  fn poll_resolve(&mut self) {
    let future = self.identify.as_ref().expect("resolve started");
    let error = future.try_await_result(Duration::ZERO).expect_err("zero caller wait must return ActorNotFound");
    assert_eq!(error.path(), &self.target.path());
    assert!(!future.is_completed(), "zero caller wait must leave Identify pending");
    self.resolution = ResolveResult::WaitLimitWithIdentifyQueued;
  }

  fn deliver_identify(&mut self) {
    self.system.run_until_idle();
    let future = self.identify.as_ref().expect("resolve started");
    assert_eq!(future.try_await_result(Duration::ZERO), Ok(self.target.clone()));
    self.resolution = ResolveResult::IdentifiedTarget;
  }
}

fn argument<T: DeserializeOwned>(step: &Step, name: &str) -> Result<T> {
  let value = step.nondet_picks.get(name).ok_or_else(|| io::Error::other(format!("missing trace argument {name}")))?;
  Ok(T::deserialize(value.clone())?)
}

fn trace_timeout(step: &Step) -> Result<Timeout> {
  Ok(Timeout::new(Duration::from_secs(argument(step, "seconds")?)))
}

impl Driver for SelectionAskDriver {
  type State = Observation;

  fn config() -> Config {
    Config { state: &["observed"], nondet: &["command"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "Init" | "ReplaceClock" => self.set_clock(argument(step, "seconds")?),
      | "AskTimed" => self.timed = Some(self.start_ask("timed", Some(trace_timeout(step)?))),
      | "AskUntimed" => self.untimed = Some(self.start_ask("untimed", None)),
      | "ReplyTimed" => {
        self.timed.as_mut().expect("timed ask started").reply(&self.probe, argument(step, "message")?)?
      },
      | "ReplyUntimed" => {
        self.untimed.as_mut().expect("untimed ask started").reply(&self.probe, argument(step, "message")?)?;
      },
      | "PollTimed" => self.timed.as_mut().expect("timed ask started").poll()?,
      | "Resolve" => self.start_resolve(trace_timeout(step)?),
      | "PollResolve" => self.poll_resolve(),
      | "DeliverIdentify" => self.deliver_identify(),
      | other => return Err(io::Error::other(format!("unknown trace command {other}")).into()),
    }
    Ok(())
  }
}

impl State<SelectionAskDriver> for Observation {
  fn from_driver(driver: &SelectionAskDriver) -> Result<Self> {
    let timed = driver.timed.as_ref();
    let untimed = driver.untimed.as_ref();
    Ok(Self {
      timed: timed.map_or(AskResult::NoAsk, |ask| ask.observed.clone()),
      untimed: untimed.map_or(AskResult::NoAsk, |ask| ask.observed.clone()),
      distinct_senders: timed.zip(untimed).is_some_and(|(left, right)| left.sender != right.sender),
      resolution: driver.resolution,
    })
  }
}

#[quint_test(
  spec = "specs/actor_selection_ask.qnt",
  test = "repliesAcrossClockReplacementTest",
  seed = "0x569",
  max_samples = 1
)]
#[ignore = "requires the repository's pinned quint on PATH"]
fn replies_across_clock_replacement() -> impl Driver {
  SelectionAskDriver::new()
}

#[quint_test(
  spec = "specs/actor_selection_ask.qnt",
  test = "identifyAfterZeroWaitTest",
  seed = "0x569",
  max_samples = 1
)]
#[ignore = "requires the repository's pinned quint on PATH"]
fn identify_after_zero_wait() -> impl Driver {
  SelectionAskDriver::new()
}
