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

//! Model-based tests that replay `specs/debug_subscriber_failure.qnt` traces
//! against a system with autoreceive and lifecycle debug on and a failure
//! catcher, via `quint-connect`.
//!
//! Each trace gets a system with one actor, a function reference that counts
//! the `ActorIdentity` answers, and one that watches the actor. When the
//! trace's `failing0` pick is true, the stream also has a `Debug` subscriber,
//! called on the spot, that panics on each `Debug` of the actor.
//!
//! - `identify` and `bugIdentify`: the actor is sent an `Identify`.
//! - `stop` and `bugStop`: the system stops the actor.
//! - `idle`: nothing.
//!
//! After each step the system runs until idle, and a panic that reaches that
//! call sets `escaped`. `identified` is the number of answers counted,
//! `running` whether the watcher has not received the actor's `Terminated`.
//!
//! The negative control replays the spec's broken steps, where the failure
//! escapes; the executor drops it, so the replay stops on `escaped`.

use alloc::{
  format,
  string::{String, ToString},
};
use core::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::panic::{catch_unwind, AssertUnwindSafe};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use crate::kernel::{
  actor::{
    logging::{Debug, LogEvent, LogLevel},
    Actor, ActorContext, ActorIdentity, DebugSettings, Identify, Props, Terminated,
  },
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  event::EventClass,
  message::Message,
  setup::ActorSystemSetup,
  sync::Arc,
  tests::{assert_all_rejected, pick_bool, rejected_as_named, run_mbt, ChannelBoundary, UnwindCatcher},
};

const SPEC: &str = "../../crates/fraktor-actor/specs/debug_subscriber_failure.qnt";
const SEED: &str = "0x1515";
const SAMPLES: usize = 40;
const STEPS: usize = 6;

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct DebugSubscriberFailureState {
  failing: bool,
  running: bool,
  escaped: bool,
  identified: i64,
}

struct Quiet;

impl Actor for Quiet {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {}
}

struct World {
  system: ActorSystem,
  actor: ActorRef,
  answers: ActorRef,
  identified: Arc<AtomicI64>,
  terminated: Arc<AtomicBool>,
  escaped: bool,
  failing: bool,
}

impl World {
  fn new(failing: bool) -> Self {
    let settings = DebugSettings::defaults().with_autoreceive(true).with_lifecycle(true);
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "DebugSubscriberFailureMbt",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(settings),
      Arc::new(UnwindCatcher),
    );
    system.event_stream().set_log_level(LogLevel::Debug);
    let actor = system.actor_of(Props::new(|| Quiet));
    let identified = Arc::new(AtomicI64::new(0));
    let counted = Arc::clone(&identified);
    let answers = system.function_ref("answers", move |_: &ActorRef, message: Message| {
      if message.is::<ActorIdentity>() {
        counted.fetch_add(1, Ordering::SeqCst);
      }
    });
    let terminated = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&terminated);
    let watcher = system.function_ref("watcher", move |_: &ActorRef, message: Message| {
      if message.is::<Terminated>() {
        seen.store(true, Ordering::SeqCst);
      }
    });
    system.watch(&watcher, &actor);
    system.run_until_idle();
    if failing {
      let source = actor.path().to_string();
      let subscriber = system.function_ref("failingDebugSubscriber", move |_: &ActorRef, message: Message| {
        if message.downcast_ref::<Debug>().is_some_and(|event| event.log_source() == source) {
          panic!("the Debug subscriber fails");
        }
      });
      assert!(system.event_stream().subscribe(Some(subscriber), EventClass::of::<Debug>()));
    }
    Self { system, actor, answers, identified, terminated, escaped: false, failing }
  }

  fn drive(&mut self) {
    let system = &mut self.system;
    if catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).is_err() {
      self.escaped = true;
    }
  }
}

#[derive(Default)]
struct DebugSubscriberFailureDriver {
  world: Option<World>,
}

impl DebugSubscriberFailureDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| std::io::Error::other("no system before init").into())
  }

  fn identify(&mut self) -> Result {
    let world = self.world()?;
    world.actor.tell(Identify::new(1_i32), world.answers.clone());
    world.drive();
    Ok(())
  }

  fn stop(&mut self) -> Result {
    let world = self.world()?;
    let actor = world.actor.clone();
    let system = &mut world.system;
    if catch_unwind(AssertUnwindSafe(|| system.stop(&actor))).is_err() {
      world.escaped = true;
    }
    world.drive();
    Ok(())
  }
}

impl State<DebugSubscriberFailureDriver> for DebugSubscriberFailureState {
  fn from_driver(driver: &DebugSubscriberFailureDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| std::io::Error::other("no system before init"))?;
    Ok(Self {
      failing: world.failing,
      running: !world.terminated.load(Ordering::SeqCst),
      escaped: world.escaped,
      identified: world.identified.load(Ordering::SeqCst),
    })
  }
}

impl Driver for DebugSubscriberFailureDriver {
  type State = DebugSubscriberFailureState;

  fn step(&mut self, step: &Step) -> Result {
    if step.nondet_picks.get("failing0").is_some() {
      self.world = Some(World::new(pick_bool(step, "failing0")?));
      return Ok(());
    }
    match step.action_taken.as_str() {
      | "identify" | "bugIdentify" => self.identify(),
      | "stop" | "bugStop" => self.stop(),
      | "idle" => Ok(()),
      | other => Err(std::io::Error::other(format!("unexpected debug subscriber failure action `{other}`")).into()),
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn debug_subscriber_failure_matches_quint_spec() {
  run_mbt(
    "debug_subscriber_failure_matches_quint_spec",
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    DebugSubscriberFailureDriver::default(),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_where_the_debug_subscriber_failure_escapes() {
  let config = Config {
    test_name: String::from("debug_subscriber_failure_stepBugUncaught"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from("stepBugUncaught")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named(
    "stepBugUncaught",
    DebugSubscriberFailureDriver::default(),
    None,
    |model, rust| model.escaped != rust.escaped,
    |observed| run_test(observed, config),
  )]);
}
