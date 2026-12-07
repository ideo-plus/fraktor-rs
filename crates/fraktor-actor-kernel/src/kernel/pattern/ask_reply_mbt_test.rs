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

use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::{cell::RefCell, time::Duration};
use std::rc::Rc;

use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::{
  Actor, ActorContext, ActorKilledException, IllegalStateException, Props, Status, Terminated,
};
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::executor::SharedTables;
use crate::kernel::message::Message;
use crate::kernel::pattern::{AskError, AskFuture};
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::ChannelBoundary;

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
    future.pipe_to(&asker);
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

fn is_stopped(cause: &(dyn core::error::Error + Send + Sync + 'static)) -> bool {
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
      | Outcome::Stopped => message.downcast_ref::<Status>().and_then(Status::cause).is_some_and(is_stopped),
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
        spec: "../../crates/fraktor-actor/specs/ask_reply.qnt".to_string(),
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

/// `source` without the `.expect(...)` of its runs. A mutant breaks what the
/// runs expect, and `quint test` writes no trace for a run that fails. The
/// adaptor cannot reach the kernel's test helpers, so this copies
/// `kernel::tests::without_expects`.
fn without_expects(source: &str) -> String {
  let mut kept = String::new();
  let mut rest = source;
  while let Some(at) = rest.find(".expect(") {
    kept.push_str(&rest[..at]);
    let mut depth = 0_usize;
    let mut end = rest.len();
    for (offset, ch) in rest[at..].char_indices() {
      match ch {
        | '(' => depth += 1,
        | ')' => {
          depth -= 1;
          if depth == 0 {
            end = at + offset + 1;
            break;
          }
        },
        | _ => {},
      }
    }
    rest = &rest[end..];
  }
  kept.push_str(rest);
  kept
}

/// The first state at which a replay differs from its model: the action
/// before it, both states, and whether the difference is the one expected.
struct Divergence {
  action: String,
  model: String,
  implementation: String,
  expected: bool,
}

struct Observation {
  action: String,
  differs: fn(&ReplyState, &ReplyState) -> bool,
  divergence: Option<Divergence>,
}

/// [`ReplyDriver`] with each state compared through [`ObservedState`], which
/// keeps the first divergence. The adaptor cannot reach the kernel's test
/// helpers, so this copies `kernel::tests::rejected_as_named` for this driver.
struct ObservedDriver {
  driver: ReplyDriver,
  observation: Rc<RefCell<Observation>>,
}

impl Driver for ObservedDriver {
  type State = ObservedState;

  fn step(&mut self, step: &Step) -> Result {
    self.observation.borrow_mut().action.clone_from(&step.action_taken);
    self.driver.step(step)
  }

  fn config() -> Config {
    ReplyDriver::config()
  }
}

/// A [`ReplyState`]. The runner compares the model's state, which has no
/// observation, with the implementation's.
struct ObservedState {
  state: ReplyState,
  observation: Option<Rc<RefCell<Observation>>>,
}

impl core::fmt::Debug for ObservedState {
  fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
    core::fmt::Debug::fmt(&self.state, f)
  }
}

impl<'de> Deserialize<'de> for ObservedState {
  fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> core::result::Result<Self, D::Error> {
    ReplyState::deserialize(deserializer).map(|state| Self { state, observation: None })
  }
}

impl PartialEq for ObservedState {
  fn eq(&self, other: &Self) -> bool {
    let same = self.state == other.state;
    let (model, implementation) = if self.observation.is_some() { (other, self) } else { (self, other) };
    if let (false, Some(observation)) = (same, implementation.observation.as_ref()) {
      let mut observation = observation.borrow_mut();
      if observation.divergence.is_none() {
        let divergence = Divergence {
          action: observation.action.clone(),
          model: format!("{:#?}", model.state),
          implementation: format!("{:#?}", implementation.state),
          expected: (observation.differs)(&model.state, &implementation.state),
        };
        observation.divergence = Some(divergence);
      }
    }
    same
  }
}

impl State<ObservedDriver> for ObservedState {
  fn from_driver(driver: &ObservedDriver) -> Result<Self> {
    Ok(Self { state: ReplyState::from_driver(&driver.driver)?, observation: Some(driver.observation.clone()) })
  }
}

/// A mutant of `specs/ask_reply.qnt`: the spec with `from` replaced by `to`,
/// whose run `run` the real address must reject at the state after action
/// `at`, where `differs(model, rust)` holds (#979).
struct RunMutant {
  name: &'static str,
  from: &'static str,
  to: &'static str,
  run: &'static str,
  at: &'static str,
  differs: fn(&ReplyState, &ReplyState) -> bool,
}

// Negative controls (#853): each mutant breaks one rule of the model, and the
// real ask reply address rejects the run it changes, at the first state that
// differs and on what the rule decides (#979). The mutant's runs keep their
// steps without their expectations.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stopping_an_ask_reply_address_rejects_each_mutant() {
  let source = std::fs::read_to_string("../../crates/fraktor-actor/specs/ask_reply.qnt").expect("read the spec");
  let mutants = [
    // A stop from the system leaves the ask pending.
    RunMutant {
      name: "system-stop-keeps-pending",
      from: "action stopFromSystem: bool = transition(complete(s, Stopped), StopFromSystem)",
      to: "action stopFromSystem: bool = transition(s, StopFromSystem)",
      run: "stopFromSystemTest",
      at: "StopFromSystem",
      differs: |model, rust| model.outcome != rust.outcome,
    },
    // A stop from the actor's context does not reach the ask (#775).
    RunMutant {
      name: "context-stop-keeps-pending",
      from: "action stopFromContext: bool = transition(complete(s, Stopped), StopFromContext)",
      to: "action stopFromContext: bool = transition(s, StopFromContext)",
      run: "stopFromContextTest",
      at: "StopFromContext",
      differs: |model, rust| model.outcome != rust.outcome,
    },
    // A stop ends the ask without telling its watcher (#705).
    RunMutant {
      name: "stop-skips-watcher-notice",
      from: "notices: r.notices + (if (r.watching) 1 else 0) }",
      to: "notices: r.notices }",
      run: "stopFromSystemTest",
      at: "StopFromSystem",
      differs: |model, rust| model.notices != rust.notices,
    },
    // Watching an address that has ended gives no notice.
    RunMutant {
      name: "watch-after-end-silent",
      from: "else { ...s, notices: s.notices + 1 }",
      to: "else s",
      run: "stopFromContextTest",
      at: "Watch",
      differs: |model, rust| model.notices != rust.notices,
    },
    // Unwatch keeps the watch.
    RunMutant {
      name: "unwatch-keeps-watching",
      from: "action unwatch: bool = transition({ ...s, watching: false }, Unwatch)",
      to: "action unwatch: bool = transition(s, Unwatch)",
      run: "unwatchBeforeStopTest",
      at: "Unwatch",
      differs: |model, rust| model.watching != rust.watching,
    },
  ];
  let mut failures = Vec::new();
  for RunMutant { name, from, to, run, at, differs } in mutants {
    assert_eq!(source.matches(from).count(), 1, "the {name} mutation names one place in the spec");
    let dir = std::env::temp_dir().join(format!("fraktor-ask-reply-mutant-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("create the mutant directory");
    let mutant = dir.join("ask_reply.qnt");
    std::fs::write(&mutant, without_expects(&source.replacen(from, to, 1))).expect("write the mutant");
    let config = TestRunner {
      test_name: format!("{run} {name}"),
      gen_config: TestConfig {
        spec: mutant.to_str().expect("a UTF-8 temporary path").to_string(),
        main: None,
        test: run.to_string(),
        max_samples: Some(1),
        seed: "0x775".to_string(),
      },
    };
    let observation = Rc::new(RefCell::new(Observation { action: String::new(), differs, divergence: None }));
    let result = run_test(ObservedDriver { driver: ReplyDriver::default(), observation: observation.clone() }, config);
    let _ = std::fs::remove_dir_all(&dir);
    let divergence = observation.borrow_mut().divergence.take();
    match (result, divergence) {
      | (Err(error), Some(divergence))
        if error.to_string() == "State invariant failed" && divergence.action == at && divergence.expected => {},
      | (Err(error), Some(divergence)) => failures.push(format!(
        "{run} {name}: expected a rejection after {at} on the difference it names, got `{error}` after {}\nmodel: {}\nimplementation: {}",
        divergence.action, divergence.model, divergence.implementation
      )),
      | (result, _) => failures.push(format!("{run} {name}: expected a rejection after {at}, got {result:?}")),
    }
  }
  assert!(failures.is_empty(), "the real address does not reject these mutants as named:\n{}", failures.join("\n"));
}
