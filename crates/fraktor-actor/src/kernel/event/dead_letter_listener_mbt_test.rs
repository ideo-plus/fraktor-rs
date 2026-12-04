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

//! Model-based tests that replay `specs/dead_letter_listener.qnt` traces against
//! [`DeadLetterListener`](super::super::DeadLetterListener) via `quint-connect`.
//!
//! Coverage note: `specs/dead_letter_listener.qnt` always initializes a finite
//! suspend duration (`duration` in `{0, 2, 5}`), so the `stopped` path of
//! `DeadLetterListener` (entered when `suspend_duration` is `None`) is outside
//! this spec's reachability and remains covered by unit tests.

use alloc::{format, string::ToString};
use core::{num::NonZeroU32, time::Duration};

use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::{
  super::DeadLetterListener, dead_letters_handle, never_suppressed, target, AnyDeadLetter, DeadLetter,
  DeadLetterLogLimit, DeadLetterSettings, Dropped, Message, UnhandledMessage,
};
use crate::kernel::{
  actor::SuppressedDeadLetter,
  actor_ref::ActorRef,
  dispatch::SystemMessage,
  tests::{pick_i64, run_mbt},
};

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Mode {
  Logging,
  Suspended,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct DeadLetterListenerState {
  mode: Mode,
  count: i64,
  now: i64,
  logged: i64,
  #[serde(rename = "lastLogCount")]
  last_log_count: i64,
  #[serde(rename = "lastNotLogged")]
  last_not_logged: i64,
  #[serde(rename = "justResumed")]
  just_resumed: bool,
}

struct DeadLetterListenerDriver {
  dead_letters: ActorRef,
  recipient: ActorRef,
  listener: DeadLetterListener,
  now: i64,
  logged: i64,
  last_log_count: i64,
  last_not_logged: i64,
  just_resumed: bool,
}

impl Default for DeadLetterListenerDriver {
  fn default() -> Self {
    let dead_letters = dead_letters_handle();
    let recipient = target();
    let listener = DeadLetterListener::new(
      DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, Some(Duration::ZERO)),
      dead_letters.clone(),
    );
    Self {
      dead_letters,
      recipient,
      listener,
      now: 0,
      logged: 0,
      last_log_count: -1,
      last_not_logged: -1,
      just_resumed: false,
    }
  }
}

impl DeadLetterListenerDriver {
  fn feed(&mut self, event: &AnyDeadLetter<'_>) -> Result {
    let now = Duration::from_secs(self.now as u64);
    if let Some(line) = self.listener.on_event(event, now, &never_suppressed) {
      self.logged += 1;
      self.last_log_count = parse_logged_count(&line)?;
      self.just_resumed = line.contains("The counter will be reset now");
      if self.just_resumed {
        self.last_not_logged = parse_not_logged_count(&line)?;
      }
    } else {
      self.just_resumed = false;
    }
    Ok(())
  }
}

fn parse_logged_count(line: &str) -> Result<i64> {
  let suffix = " dead letters encountered";
  let end =
    line.find(suffix).ok_or_else(|| std::io::Error::other(format!("missing `{suffix}` in log line: {line}")))?;
  let before = &line[..end];
  let open =
    before.rfind('[').ok_or_else(|| std::io::Error::other(format!("missing `[` before count in log line: {line}")))?;
  let close =
    before.rfind(']').ok_or_else(|| std::io::Error::other(format!("missing `]` after count in log line: {line}")))?;
  Ok(before[open + 1..close].parse::<i64>()?)
}

fn parse_not_logged_count(line: &str) -> Result<i64> {
  let prefix = ", of which ";
  let suffix = " were not logged.";
  let start =
    line.find(prefix).ok_or_else(|| std::io::Error::other(format!("missing `{prefix}` in resume log line: {line}")))?
      + prefix.len();
  let rest = &line[start..];
  let end =
    rest.find(suffix).ok_or_else(|| std::io::Error::other(format!("missing `{suffix}` in resume log line: {line}")))?;
  Ok(rest[..end].parse::<i64>()?)
}

impl State<DeadLetterListenerDriver> for DeadLetterListenerState {
  fn from_driver(driver: &DeadLetterListenerDriver) -> Result<Self> {
    let mode = if driver.listener.suspended_until.is_some() { Mode::Suspended } else { Mode::Logging };
    Ok(Self {
      mode,
      count: i64::from(driver.listener.count),
      now: driver.now,
      logged: driver.logged,
      last_log_count: driver.last_log_count,
      last_not_logged: driver.last_not_logged,
      just_resumed: driver.just_resumed,
    })
  }
}

impl Driver for DeadLetterListenerDriver {
  type State = DeadLetterListenerState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" | "Start" => {
        let l = pick_i64(step, "l")?;
        let d = pick_i64(step, "d")?;
        let limit = if l < 0 {
          DeadLetterLogLimit::Unlimited
        } else {
          let non_zero =
            NonZeroU32::new(l as u32).ok_or_else(|| std::io::Error::other(format!("unexpected zero limit `{l}`")))?;
          DeadLetterLogLimit::Count(non_zero)
        };
        let duration = Duration::from_secs(d as u64);
        self.listener =
          DeadLetterListener::new(DeadLetterSettings::new(limit, Some(duration)), self.dead_letters.clone());
        self.now = 0;
        self.logged = 0;
        self.last_log_count = -1;
        self.last_not_logged = -1;
        self.just_resumed = false;
      },
      | "receiveDeadLetter" | "Counted" => {
        let dead = DeadLetter::from_message(Message::new(1_i32), self.recipient.clone(), self.recipient.clone());
        self.feed(&AnyDeadLetter::DeadLetter(&dead))?;
      },
      | "receiveDropped" => {
        let dropped = Dropped::new(2_i32, "queue full", self.recipient.clone(), self.recipient.clone());
        self.feed(&AnyDeadLetter::Dropped(&dropped))?;
      },
      | "receiveUnhandled" => {
        let unhandled = UnhandledMessage::new(3_i32, self.recipient.clone(), self.recipient.clone());
        self.feed(&AnyDeadLetter::Unhandled(&unhandled))?;
      },
      | "receiveSuppressed" | "SuppressedEvent" => {
        let suppressed = SuppressedDeadLetter::from_message(
          Message::new(SystemMessage::Terminate),
          self.recipient.clone(),
          self.dead_letters.clone(),
        );
        self.feed(&AnyDeadLetter::Suppressed(&suppressed))?;
      },
      | "tick" | "AdvanceClock" => {
        self.now += 1;
        self.just_resumed = false;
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
fn dead_letter_listener_matches_quint_spec() {
  run_mbt(
    "dead_letter_listener_matches_quint_spec",
    "specs/dead_letter_listener.qnt",
    None,
    "0x12345",
    50,
    20,
    DeadLetterListenerDriver::default(),
  );
}

#[derive(Default)]
struct DeadLetterListenerReplay(DeadLetterListenerDriver);

impl Driver for DeadLetterListenerReplay {
  type State = DeadLetterListenerState;

  fn config() -> quint_connect::Config {
    // `quint test` exports the input tag recorded by each scenario step.
    quint_connect::Config { state: &[], nondet: &["replayInput"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    self.0.step(step)
  }
}

impl State<DeadLetterListenerReplay> for DeadLetterListenerState {
  fn from_driver(driver: &DeadLetterListenerReplay) -> Result<Self> {
    Self::from_driver(&driver.0)
  }
}

fn replay_listener_scenario(test: &str) {
  let config = Config {
    test_name: test.to_string(),
    gen_config: TestConfig {
      spec: "../../docs/design/specs/dead_letter_listener_test.qnt".to_string(),
      main: Some("dead_letter_listener_test".to_string()),
      test: test.to_string(),
      max_samples: Some(1),
      seed: "0x12345".to_string(),
    },
  };
  run_test(DeadLetterListenerReplay::default(), config).unwrap();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn resets_count_after_deadline() {
  replay_listener_scenario("resetAfterDeadlineTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn does_not_count_suppressed_events() {
  replay_listener_scenario("suppressedEventTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn does_not_log_while_suspended() {
  replay_listener_scenario("noLogWhileSuspendedTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stays_suspended_at_deadline() {
  replay_listener_scenario("staysSuspendedAtDeadlineTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn reports_exact_not_logged_count_on_resume() {
  replay_listener_scenario("resumeNotLoggedCountTest");
}
