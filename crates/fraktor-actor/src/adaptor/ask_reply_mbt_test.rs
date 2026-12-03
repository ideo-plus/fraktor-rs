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

use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::adaptor::{AskError, AskFuture, ChannelBoundary};
use crate::kernel::actor::{
  Actor, ActorContext, ActorKilledException, IllegalStateException, Props, Status, Terminated,
};
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::executor::SharedTables;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, Weak};

enum ReplierCommand {
  Watch(ActorRef),
  Unwatch(ActorRef),
  Stop(ActorRef),
}

#[derive(Default)]
struct Observed {
  replier: Option<ActorRef>,
  notices: Vec<Terminated>,
}

struct Responder(Arc<Mutex<Observed>>);

impl Actor for Responder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(command) = message.downcast_ref::<ReplierCommand>() {
      match command {
        | ReplierCommand::Watch(replier) => drop(context.watch(replier)),
        | ReplierCommand::Unwatch(replier) => drop(context.unwatch(replier)),
        | ReplierCommand::Stop(replier) => context.stop(replier),
      }
    } else if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.0.lock().notices.push(notice.clone());
    } else {
      self.0.lock().replier = Some(context.sender());
    }
  }
}

struct Fixture {
  system: ActorSystem,
  shared: Arc<SharedTables>,
  responder: ActorRef,
  replier: ActorRef,
  future: AskFuture,
  replies: Arc<Mutex<Vec<Message>>>,
  observed: Arc<Mutex<Observed>>,
}

impl Fixture {
  fn start() -> Result<Self> {
    let mut system = ActorSystem::new("AskReplyMBT", Arc::new(ChannelBoundary::new()));
    let shared = system
      .dead_letters()
      .dead_letters_owner()
      .and_then(Weak::upgrade)
      .ok_or_else(|| IllegalStateException::new("ask system is missing".into()))?;
    let observed = Arc::new(Mutex::new(Observed::default()));
    let responder = system.actor_of({
      let observed = observed.clone();
      Props::new(move || Responder(observed.clone()))
    });
    let replies = Arc::new(Mutex::new(Vec::new()));
    let asker = system.function_ref("asker", {
      let replies = replies.clone();
      move |_, message| replies.lock().push(message)
    });
    let future = responder.ask("question");
    future.pipe_to(asker);
    system.run_until_idle();
    let replier =
      observed.lock().replier.take().ok_or_else(|| IllegalStateException::new("ask was not delivered".into()))?;
    Ok(Self { system, shared, responder, replier, future, replies, observed })
  }

  fn command(&self, command: ReplierCommand) {
    self.responder.tell(command, self.system.dead_letters());
  }

  fn step(&mut self, action: &str) -> Result {
    match action {
      | "Reply" => self.replier.tell("reply", self.responder.clone()),
      | "Watch" => self.command(ReplierCommand::Watch(self.replier.clone())),
      | "Unwatch" => self.command(ReplierCommand::Unwatch(self.replier.clone())),
      | "StopFromSystem" => self.system.stop(&self.replier),
      | "StopFromContext" => self.command(ReplierCommand::Stop(self.replier.clone())),
      | other => return Err(IllegalStateException::new(format!("unexpected ask action {other}")).into()),
    }
    self.system.run_until_idle();
    Ok(())
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  Pending,
  Replied,
  Stopped,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct ReplyState {
  outcome: Outcome,
  replies: usize,
  watching: bool,
  notices: usize,
}

#[derive(Default)]
struct ReplyDriver(Option<Fixture>);

impl Driver for ReplyDriver {
  type State = ReplyState;

  fn config() -> Config {
    Config { state: &["s"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    if step.action_taken == "Start" {
      self.0 = Some(Fixture::start()?);
      return Ok(());
    }
    self.0.as_mut().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?.step(&step.action_taken)
  }
}

fn is_stopped(cause: &(dyn core::error::Error + 'static)) -> bool {
  cause.downcast_ref::<ActorKilledException>().is_some_and(|stopped| stopped.message() == "Stopped")
}

impl State<ReplyDriver> for ReplyState {
  fn from_driver(driver: &ReplyDriver) -> Result<Self> {
    let fixture = driver.0.as_ref().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?;
    if fixture.system.is_terminated() {
      return Err(IllegalStateException::new("stopping the reply address terminated the system".into()).into());
    }
    let outcome = match fixture.future.try_await_result(Duration::ZERO) {
      | Err(AskError::WaitTimedOut) => Outcome::Pending,
      | Ok(message) if message.downcast_ref::<&str>() == Some(&"reply") => Outcome::Replied,
      | Err(AskError::Failed(cause)) if is_stopped(cause.as_ref()) => Outcome::Stopped,
      | other => return Err(IllegalStateException::new(format!("unexpected ask result {other:?}")).into()),
    };
    let replies = fixture.replies.lock();
    let expected_payload = |message: &Message| match outcome {
      | Outcome::Pending => false,
      | Outcome::Replied => message.downcast_ref::<&str>() == Some(&"reply"),
      | Outcome::Stopped => {
        message.downcast_ref::<Status>().and_then(Status::cause).is_some_and(|cause| is_stopped(cause.as_ref()))
      },
    };
    if !replies.iter().all(expected_payload) {
      return Err(IllegalStateException::new(format!("unexpected piped replies {replies:?}")).into());
    }
    let observed = fixture.observed.lock();
    for notice in &observed.notices {
      if notice.target() != &fixture.replier || !notice.existence_confirmed() || notice.address_terminated() {
        return Err(IllegalStateException::new(format!("unexpected DeathWatch notification {notice:?}")).into());
      }
    }
    Ok(Self {
      outcome,
      replies: replies.len(),
      watching: fixture.shared.is_watching(&fixture.responder, &fixture.replier),
      notices: observed.notices.len(),
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stopping_an_ask_reply_address_mbt() {
  for test in ["stopFromSystemTest", "stopFromContextTest", "stopAfterReplyTest", "unwatchBeforeStopTest"] {
    let config = TestRunner {
      test_name: test.to_string(),
      gen_config: TestConfig {
        spec: "specs/ask_reply.qnt".to_string(),
        main: None,
        test: test.to_string(),
        max_samples: Some(1),
        seed: "0x775".to_string(),
      },
    };
    if let Err(error) = run_test(ReplyDriver::default(), config) {
      panic!("{test}: {error:#}");
    }
  }
}
