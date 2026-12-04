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

//! Replays `specs/retry.qnt` against the polled `retry_with` future.

use alloc::rc::Rc;
use alloc::string::String;
use alloc::vec::Vec;
use alloc::{boxed::Box, format};
use core::cell::RefCell;
use core::future::{poll_fn, Future};
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};

use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::super::retry_with;
use crate::kernel::tests::{pick_i64, run_mbt};

type AttemptResult = core::result::Result<i64, i64>;
type Retry = Pin<Box<dyn Future<Output = AttemptResult>>>;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  Unpolled,
  Attempting,
  Waiting,
  Completed {
    #[serde(deserialize_with = "phase_result")]
    value: i64,
  },
  Dropped,
}

// ITF buffers integers inside tagged variants as decimal strings.
fn phase_result<'de, D: Deserializer<'de>>(deserializer: D) -> core::result::Result<i64, D::Error> {
  String::deserialize(deserializer)?.parse().map_err(serde::de::Error::custom)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Wait {
  number: usize,
  deadline: i64,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct RetryState {
  phase: Phase,
  additional_attempts: usize,
  now: i64,
  started_at: Vec<i64>,
  waits: Vec<Wait>,
}

#[derive(Default)]
struct Observations {
  now: i64,
  attempt_result: Option<AttemptResult>,
  active: Option<Phase>,
  started_at: Vec<i64>,
  waits: Vec<Wait>,
}

struct ActiveFuture(Rc<RefCell<Observations>>);

impl ActiveFuture {
  fn new(observations: Rc<RefCell<Observations>>, phase: Phase) -> Self {
    assert!(observations.borrow_mut().active.replace(phase).is_none(), "attempt and wait futures overlapped");
    Self(observations)
  }
}

impl Drop for ActiveFuture {
  fn drop(&mut self) {
    self.0.borrow_mut().active = None;
  }
}

fn attempt(observations: Rc<RefCell<Observations>>) -> impl Future<Output = AttemptResult> {
  let now = observations.borrow().now;
  observations.borrow_mut().started_at.push(now);
  let active = ActiveFuture::new(observations, Phase::Attempting);
  poll_fn(move |_| active.0.borrow_mut().attempt_result.take().map_or(Poll::Pending, Poll::Ready))
}

fn wait(observations: Rc<RefCell<Observations>>, number: NonZeroUsize) -> impl Future<Output = ()> {
  let deadline = observations.borrow().now + 2;
  observations.borrow_mut().waits.push(Wait { number: number.get(), deadline });
  let active = ActiveFuture::new(observations, Phase::Waiting);
  poll_fn(move |_| if active.0.borrow().now >= deadline { Poll::Ready(()) } else { Poll::Pending })
}

#[derive(Default)]
struct RetryDriver {
  additional_attempts: usize,
  observations: Rc<RefCell<Observations>>,
  retry: Option<Retry>,
  completed: Option<AttemptResult>,
}

impl RetryDriver {
  fn new(additional_attempts: usize) -> Self {
    let observations = Rc::new(RefCell::new(Observations::default()));
    let attempt_observations = Rc::clone(&observations);
    let wait_observations = Rc::clone(&observations);
    let retry = retry_with(
      move || Ok(attempt(Rc::clone(&attempt_observations))),
      additional_attempts,
      core::result::Result::is_err,
      move |number| wait(Rc::clone(&wait_observations), number),
    );
    Self { additional_attempts, observations, retry: Some(Box::pin(retry)), completed: None }
  }

  fn poll(&mut self) {
    let retry = self.retry.as_mut().expect("active retry");
    if let Poll::Ready(result) = retry.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
      self.completed = Some(result);
    }
  }

  fn finish_attempt(&mut self, accepted: bool) {
    let mut observations = self.observations.borrow_mut();
    let number = i64::try_from(observations.started_at.len()).expect("bounded attempt history");
    observations.attempt_result = Some(if accepted { Ok(number) } else { Err(number) });
    drop(observations);
    self.poll();
  }
}

impl State<RetryDriver> for RetryState {
  fn from_driver(driver: &RetryDriver) -> Result<Self> {
    let observations = driver.observations.borrow();
    let phase = match (driver.retry.is_some(), driver.completed, observations.active) {
      | (true, None, None) => Phase::Unpolled,
      | (true, None, Some(active)) => active,
      | (true, Some(result), None) => Phase::Completed { value: result.unwrap_or_else(|error| -error) },
      | (false, None, None) => Phase::Dropped,
      | _ => return Err(std::io::Error::other("a completed or dropped retry retained an active future").into()),
    };
    Ok(Self {
      phase,
      additional_attempts: driver.additional_attempts,
      now: observations.now,
      started_at: observations.started_at.clone(),
      waits: observations.waits.clone(),
    })
  }
}

impl Driver for RetryDriver {
  type State = RetryState;

  fn config() -> Config {
    Config { state: &["state"], ..Config::default() }
  }

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      // Quint 0.32 can label the first frame `step` while retaining the init pick.
      | "init" | "step" => *self = Self::new(usize::try_from(pick_i64(step, "budget")?)?),
      | "start" => self.poll(),
      | "accept" => self.finish_attempt(true),
      | "reject" => self.finish_attempt(false),
      | "tick" => {
        self.observations.borrow_mut().now += 1;
        self.poll();
      },
      | "cancel" => drop(self.retry.take()),
      | action => return Err(std::io::Error::other(format!("unknown retry action: {action}")).into()),
    }
    Ok(())
  }
}

#[test]
fn dropping_retry_releases_the_active_future() {
  for phase in [Phase::Attempting, Phase::Waiting] {
    let mut driver = RetryDriver::new(2);
    driver.poll();
    if phase == Phase::Waiting {
      driver.finish_attempt(false);
    }
    assert_eq!(RetryState::from_driver(&driver).unwrap().phase, phase);
    let observations = Rc::downgrade(&driver.observations);

    drop(driver.retry.take());

    let state = RetryState::from_driver(&driver).unwrap();
    assert_eq!(state.phase, Phase::Dropped);
    assert_eq!(state.started_at, [0]);
    drop(driver);
    assert!(observations.upgrade().is_none());
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn retry_matches_quint_spec() {
  run_mbt(
    "retry_matches_quint_spec",
    "../../crates/fraktor-actor/specs/retry.qnt",
    None,
    "0x303",
    1_000,
    10,
    RetryDriver::default(),
  );
}
