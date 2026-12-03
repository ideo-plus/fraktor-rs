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

//! Replays `specs/test_actor_ref_held.qnt` against a real `TestActorRef`
//! through `quint-connect`.
//!
//! The model says what Pekko's `underlyingActor` returns while a failure in
//! the supervision chain above the read actor waits for a decision, and how
//! a read of the running actor follows its mailbox. The driver builds the
//! chain `root -> a -> b -> c`, with `c` a `TestActorRef`, performs each
//! model action on it and reads back the decision count, `c`'s current
//! instance and the last read:
//!
//! - `raise`: `a`, `b` or `c` fails on a message, and the failure waits;
//! - `sendUser`: a message is queued at `c`;
//! - `read`: `TestActorRef::underlying_snapshot`, caught when it panics;
//! - `decide`: the waiting failure's parent decides and the system settles,
//!   except that a restart of `c` whose `post_restart` fails stops at the
//!   second failure, before its decision.
//!
//! The helper below follows `run_mbt` in `kernel::tests`, which an
//! integration test cannot reach.

use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::supervision::{Directive, SupervisorStrategy};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::TestActorRef;
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

const SPEC_SYSTEM_NAME: &str = "TestActorRefHeldMbt";

const RESTART: u8 = 0;
const STOP: u8 = 1;

fn resolve_seed(default_seed: &str) -> String {
  match std::env::var("QUINT_SEED") {
    | Ok(value) if !value.is_empty() => value,
    | _ => default_seed.to_string(),
  }
}

fn run_mbt<D: Driver>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  default_seed: &str,
  max_samples: usize,
  max_steps: usize,
  driver: D,
) {
  let config = Config {
    test_name: test_name.to_string(),
    gen_config: RunConfig {
      spec: spec.to_string(),
      main: main.map(str::to_string),
      init: None,
      step: None,
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: resolve_seed(default_seed),
    },
  };
  if let Err(err) = run_test(driver, config) {
    panic!("{err}");
  }
}

fn pick<T: DeserializeOwned>(step: &Step, name: &str) -> Result<T> {
  let pick =
    step.nondet_picks.get(name).ok_or_else(|| std::io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(pick.clone())?)
}

fn other(message: String) -> std::io::Error {
  std::io::Error::other(message)
}

/// What every actor of one trace shares with the driver.
#[derive(Default)]
struct Shared {
  decisions: AtomicUsize,
  directive: AtomicU8,
  generations: AtomicI64,
  fatal_armed: AtomicBool,
  fatal_fired: AtomicBool,
  current: Mutex<Snap>,
  a: Mutex<Option<ActorRef>>,
  b: Mutex<Option<ActorRef>>,
}

impl Shared {
  /// Answers the directive the driver set for this decision, and counts it.
  fn strategy(self: &Arc<Self>) -> SupervisorStrategy {
    let shared = Arc::clone(self);
    SupervisorStrategy::one_for_one(10)
      .with_decider(move |_, _| {
        shared.decisions.fetch_add(1, Ordering::Relaxed);
        if shared.directive.load(Ordering::Relaxed) == STOP {
          Directive::Stop
        } else {
          Directive::Restart
        }
      })
      .with_logging_enabled(false)
  }
}

struct Fail;

struct UserMsg;

/// The instance of `c` a read sees.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Snap {
  gen: i64,
  failures: i64,
  count: i64,
}

/// `root`, `a` and `b`: each starts its next actor when it has one, fails on
/// [`Fail`], and decides on its child's failures through [`Shared`].
struct Node {
  shared: Arc<Shared>,
  next: Option<&'static str>,
}

impl Actor for Node {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    let Some(name) = self.next else {
      return;
    };
    let shared = Arc::clone(&self.shared);
    let next = if name == "a" { Some("b") } else { None };
    let child = context
      .actor_of(Props::new(move || Node { shared: Arc::clone(&shared), next }), name)
      .expect("the next node starts");
    let slot = if name == "a" { &self.shared.a } else { &self.shared.b };
    *slot.lock().unwrap() = Some(child);
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if message.is::<Fail>() {
      panic!("held decision");
    }
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.shared.strategy()
  }
}

/// `c`, the read actor. Its first `post_restart` after the driver arms it
/// fails, which keeps the fresh instance and marks `c` failed fatally.
struct Target {
  shared: Arc<Shared>,
  snap: Snap,
}

impl Target {
  fn publish(&self) {
    *self.shared.current.lock().unwrap() = self.snap;
  }
}

impl Actor for Target {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if message.is::<UserMsg>() {
      self.snap.count += 1;
      self.publish();
    } else if message.is::<Fail>() {
      self.snap.failures += 1;
      self.publish();
      panic!("held decision");
    }
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>) {
    if self.shared.fatal_armed.swap(false, Ordering::Relaxed) {
      self.shared.fatal_fired.store(true, Ordering::Relaxed);
      panic!("post_restart fails once");
    }
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(self.snap))
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct ReadView {
  kind: String,
  gen: i64,
  failures: i64,
  count: i64,
}

impl ReadView {
  fn none() -> Self {
    Self { kind: String::from("none"), gen: 0, failures: 0, count: 0 }
  }
}

struct World {
  spec: FraktorSpec,
  shared: Arc<Shared>,
  step_boundary: ActorRef,
  c: TestActorRef,
  pending: Option<String>,
  last_read: ReadView,
}

impl World {
  fn new() -> Self {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let shared = Arc::new(Shared::default());
    let root_shared = Arc::clone(&shared);
    spec.system_mut().actor_of(Props::new(move || Node { shared: Arc::clone(&root_shared), next: Some("a") }));
    let step_boundary =
      spec.system_mut().actor_of(Props::new(|| Node { shared: Arc::new(Shared::default()), next: None }));
    spec.system_mut().run_until_idle();
    let b = shared.b.lock().unwrap().clone().expect("b is published");
    let target_shared = Arc::clone(&shared);
    let props = Props::new(move || {
      let gen = target_shared.generations.fetch_add(1, Ordering::Relaxed) + 1;
      let target = Target { shared: Arc::clone(&target_shared), snap: Snap { gen, failures: 0, count: 0 } };
      target.publish();
      target
    });
    let c = TestActorRef::from_props_with_supervisor(spec.system_mut(), props, &b);
    spec.system_mut().run_until_idle();
    Self { spec, shared, step_boundary, c, pending: None, last_read: ReadView::none() }
  }

  fn decisions(&self) -> usize {
    self.shared.decisions.load(Ordering::Relaxed)
  }

  fn raise(&mut self, who: &str, fatal_restart: bool) -> Result {
    let sender = self.spec.system().dead_letters();
    self.shared.fatal_armed.store(who == "c" && fatal_restart, Ordering::Relaxed);
    match who {
      | "c" => self.c.tell(Fail, sender),
      | "a" | "b" => {
        let slot = if who == "a" { &self.shared.a } else { &self.shared.b };
        let node = slot.lock().unwrap().clone().ok_or_else(|| other(format!("{who} is not published")))?;
        node.tell(Fail, sender);
      },
      | _ => return Err(other(format!("unknown actor `{who}`")).into()),
    }
    if !self.spec.system_mut().run_one() {
      return Err(other(format!("{who} did not take its failing message")).into());
    }
    self.pending = Some(who.to_string());
    Ok(())
  }

  fn read(&mut self) -> Result {
    let c = &self.c;
    let read = panic::catch_unwind(AssertUnwindSafe(|| c.underlying_snapshot::<Snap>()));
    self.last_read = match read {
      | Ok(snap) => ReadView { kind: String::from("value"), gen: snap.gen, failures: snap.failures, count: snap.count },
      | Err(payload) => {
        let message = payload
          .downcast_ref::<String>()
          .cloned()
          .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_string()))
          .unwrap_or_default();
        if !message.contains("underlying actor is terminated") {
          return Err(other(format!("the read panicked: {message}")).into());
        }
        ReadView { kind: String::from("terminated"), gen: 0, failures: 0, count: 0 }
      },
    };
    Ok(())
  }

  /// Runs the system up to the idle actor's message: `run_one` skips
  /// system-only turns, so it stops after the work queued before it.
  fn step(&mut self) -> Result {
    self.step_boundary.tell((), self.spec.system().dead_letters());
    if !self.spec.system_mut().run_one() {
      return Err(other(String::from("the idle actor did not take the step message")).into());
    }
    Ok(())
  }

  fn decide(&mut self, directive: &str) -> Result {
    let pending = self.pending.take().ok_or_else(|| other(String::from("decide without a pending failure")))?;
    let restart = match directive {
      | "Restart" => true,
      | "Stop" => false,
      | _ => return Err(other(format!("unknown directive `{directive}`")).into()),
    };
    self.shared.directive.store(if restart { RESTART } else { STOP }, Ordering::Relaxed);
    let before = self.decisions();
    if pending == "c" && restart && self.shared.fatal_armed.load(Ordering::Relaxed) {
      self.shared.fatal_fired.store(false, Ordering::Relaxed);
      for _ in 0..4 {
        if self.shared.fatal_fired.load(Ordering::Relaxed) {
          break;
        }
        self.step()?;
      }
      if !self.shared.fatal_fired.load(Ordering::Relaxed) || self.decisions() != before + 1 {
        return Err(other(String::from("the restart of c did not stop at its failed post_restart")).into());
      }
      self.pending = Some(pending);
    } else {
      self.spec.system_mut().run_until_idle();
      if self.decisions() != before + 1 {
        return Err(other(format!("expected one decision on {pending}, saw {}", self.decisions() - before)).into());
      }
    }
    Ok(())
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct HeldState {
  #[serde(rename = "cAlive")]
  c_alive: bool,
  #[serde(rename = "cGen")]
  c_gen: i64,
  #[serde(rename = "cFailures")]
  c_failures: i64,
  #[serde(rename = "cCount")]
  c_count: i64,
  decisions: i64,
  #[serde(rename = "lastRead")]
  last_read: ReadView,
}

impl State<HeldDriver> for HeldState {
  fn from_driver(driver: &HeldDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| other(String::from("no world before init")))?;
    let current = *world.shared.current.lock().unwrap();
    Ok(Self {
      c_alive: !world.c.is_terminated(),
      c_gen: current.gen,
      c_failures: current.failures,
      c_count: current.count,
      decisions: i64::try_from(world.decisions()).map_err(|error| other(error.to_string()))?,
      last_read: world.last_read.clone(),
    })
  }
}

#[derive(Default)]
struct HeldDriver {
  world: Option<World>,
}

impl HeldDriver {
  fn world(&mut self) -> Result<&mut World> {
    Ok(self.world.as_mut().ok_or_else(|| other(String::from("no world before init")))?)
  }
}

impl Driver for HeldDriver {
  type State = HeldState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => {
        if let Some(mut old) = self.world.take() {
          old.spec.terminate();
        }
        self.world = Some(World::new());
      },
      | "raise" => {
        let who = pick::<String>(step, "who")?.to_lowercase();
        let fatal_restart = pick::<bool>(step, "fatalRestart")?;
        self.world()?.raise(&who, fatal_restart)?;
      },
      | "sendUser" => {
        let world = self.world()?;
        world.c.tell(UserMsg, world.spec.system().dead_letters());
      },
      | "read" => self.world()?.read()?,
      | "decide" => {
        let directive = pick::<String>(step, "directive")?;
        self.world()?.decide(&directive)?;
      },
      | action => return Err(other(format!("unexpected test_actor_ref_held action `{action}`")).into()),
    }
    Ok(())
  }
}

/// Seed 0xa1737 with 150 samples of at most 12 steps reads `c` while a
/// failure of `a`, of `b` and of `c` waits, after a failed `post_restart`,
/// and while running with queued messages, before and after a fatal
/// restart. `QUINT_SEED` replaces the seed.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn test_actor_ref_held_mbt() {
  run_mbt("test_actor_ref_held_mbt", "specs/test_actor_ref_held.qnt", None, "0xa1737", 150, 12, HeldDriver::default());
}
