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

// Replays the runs of `specs/system_termination.qnt` on a real system (#739).
//
// The traces come from `system_termination_traces.json`, written by
// `scripts/quint_run_fixtures.py`; each state keeps the action that led to it.
// The inputs of the model are driven here: `request(Individual)` stops the
// leaf, `request(System)` ends the system, the hook actions register, stop, or
// release a termination hook, and `stopSystemChild` stops the child of
// `/system` through `ActorSystem::stop`. Everything else the model does
// (`postStop`, `closeRef`, `finish`, and the phases of the system guardian)
// is the system's own work, so the replay compares the model with the system
// wherever the system has nothing left to do: before each input and at the
// end of the run.
//
// What is compared: the log of the model, recorded in the same words by the
// leaf's `post_stop_with_context`, the handler of its function ref, and a
// recorder in a second system that watches the function ref and each actor
// of the log; the hooks that received `TerminationHook`, which in the model
// are the hooks registered when the system guardian starts to terminate; and
// whether the system has ended, which in the model is the end of the root.
// The sources in Pekko v2.0.0 are the ones `system_termination_test.rs`
// names: `FaultHandling.scala:180-266` and `ActorRefProvider.scala:346-377`.
//
// The negative controls replay the runs of the broken copies of the spec that
// `scripts/quint_run_fixtures.py` writes (#882), and check where the system
// rejects each one.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::kernel::actor::{
  Actor, ActorContext, FunctionRef, Props, RegisterTerminationHook, Terminated, TerminationHook, TerminationHookDone,
};
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::actor_system::ActorSystem;
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::supervision::SupervisorStrategy;

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
  fn push(&self, entry: impl Into<String>) {
    self.0.lock().expect("the log").push(entry.into());
  }

  fn entries(&self) -> Vec<String> {
    self.0.lock().expect("the log").clone()
  }
}

/// One state of a run, with the action that led to it.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  action: String,
  log: Vec<String>,
  hooks: std::collections::BTreeSet<String>,
  sg_phase: String,
}

// Written by scripts/quint_run_fixtures.py. A mutant's fixture holds only
// some of the runs.
#[derive(Default, serde::Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  individual_test: Vec<Step>,
  ordinary_test: Vec<Step>,
  termination_hooks_test: Vec<Step>,
  hook_died_before_user_test: Vec<Step>,
  duplicate_hook_registration_test: Vec<Step>,
  stop_child_while_waiting_test: Vec<Step>,
}

impl Traces {
  fn load(text: &str) -> Self {
    itf::from_str(text).expect("decode the system termination traces")
  }

  fn runs(self) -> Vec<(&'static str, Vec<Step>)> {
    [
      ("individualTest", self.individual_test),
      ("ordinaryTest", self.ordinary_test),
      ("terminationHooksTest", self.termination_hooks_test),
      ("hookDiedBeforeUserTest", self.hook_died_before_user_test),
      ("duplicateHookRegistrationTest", self.duplicate_hook_registration_test),
      ("stopChildWhileWaitingTest", self.stop_child_while_waiting_test),
    ]
    .into_iter()
    .filter(|(_, steps)| !steps.is_empty())
    .collect()
  }
}

/// What the replay compares at a point where the system has nothing left to do.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
  log: Vec<String>,
  notified: BTreeMap<String, usize>,
  terminated: bool,
}

impl Observed {
  fn differing(&self, other: &Self) -> Vec<&'static str> {
    [
      ("log", self.log != other.log),
      ("notified", self.notified != other.notified),
      ("terminated", self.terminated != other.terminated),
    ]
    .into_iter()
    .filter_map(|(field, differs)| differs.then_some(field))
    .collect()
  }
}

/// The first point of a run where the model and the system differ.
struct Difference {
  state: usize,
  action: String,
  fields: Vec<&'static str>,
  model: Observed,
  system: Observed,
}

impl std::fmt::Display for Difference {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    write!(
      f,
      "state {} after {}: {:?} differ; model {:?}, system {:?}",
      self.state, self.action, self.fields, self.model, self.system
    )
  }
}

type HeldRef = Arc<Mutex<Option<FunctionRef>>>;

/// The leaf of the model: it owns a function ref whose handler records
/// `handler`, and its `post_stop` records `postStop` and tells the ref once.
struct Leaf {
  reference: HeldRef,
  log: Log,
}

impl Actor for Leaf {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}

  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    let log = self.log.clone();
    let reference = context.add_function_ref(move |_: &ActorRef, _: Message| log.push("handler"));
    *self.reference.lock().expect("the slot") = Some(reference);
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) {
    self.log.push("postStop");
    let reference = self.reference.lock().expect("the slot").clone().expect("the leaf made its ref");
    reference.tell("from post_stop", context.self_ref());
  }
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

/// The parent of the model, with the leaf and its sibling.
struct Parent {
  reference: HeldRef,
  log: Log,
}

impl Actor for Parent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}

  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    let reference = self.reference.clone();
    let log = self.log.clone();
    context
      .actor_of(Props::new(move || Leaf { reference: reference.clone(), log: log.clone() }), "leaf")
      .expect("the leaf's name is free");
    context.actor_of(Props::new(|| Idle), "sibling").expect("the sibling's name is free");
  }
}

/// A termination hook that registers, and answers `TerminationHook`, when the
/// replay tells it to.
struct Hook {
  system_guardian: ActorRef,
  notified: Arc<Mutex<usize>>,
}

impl Actor for Hook {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.is::<TerminationHook>() {
      *self.notified.lock().expect("the count") += 1;
    } else if message == "register" {
      context.tell(&self.system_guardian, RegisterTerminationHook);
    } else if message == "release" {
      context.tell(&self.system_guardian, TerminationHookDone);
    }
  }
}

struct World {
  system: ActorSystem,
  // Keeps the recorder's system running while `system` ends.
  _outside: ActorSystem,
  log: Log,
  leaf: ActorRef,
  system_child: ActorRef,
  hooks: BTreeMap<String, (ActorRef, Arc<Mutex<usize>>)>,
}

impl World {
  fn new(name: &str) -> Self {
    let mut system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
    let log = Log::default();
    let reference = HeldRef::default();
    let parent = system
      .actor_of_named(
        Props::new({
          let reference = reference.clone();
          let log = log.clone();
          move || Parent { reference: reference.clone(), log: log.clone() }
        }),
        "parent",
      )
      .expect("the parent's name is free");
    let root = system.dead_letters().path().parent();
    let system_guardian = system.resolve_actor_ref(&root.with_child("system"));
    // A child of `/system` whose end comes after the termination hooks; the
    // hooks run below it. `ActorSystem::stop` sends it `StopChild` through
    // `/system`.
    let system_child = system
      .downgrade()
      .try_spawn_child(
        &system_guardian,
        Props::new(|| Idle),
        Some("systemChild"),
        SupervisorStrategy::default_strategy(),
      )
      .expect("a live system guardian takes a child");
    system.run_until_idle();
    let mut hooks = BTreeMap::new();
    for name in ["hookA", "hookB"] {
      let notified = Arc::new(Mutex::new(0));
      let props = Props::new({
        let system_guardian = system_guardian.clone();
        let notified = notified.clone();
        move || Hook { system_guardian: system_guardian.clone(), notified: notified.clone() }
      });
      let hook = system
        .downgrade()
        .try_spawn_child(&system_child, props, Some(name), SupervisorStrategy::default_strategy())
        .expect("a live parent takes a hook");
      hooks.insert(name.to_string(), (hook, notified));
    }
    system.run_until_idle();

    let leaf = system.resolve_actor_ref(&parent.path().with_child("leaf"));
    let sibling = system.resolve_actor_ref(&parent.path().with_child("sibling"));
    let handler_ref = reference.lock().expect("the slot").clone().expect("the leaf made its ref").as_actor_ref();
    let labels = vec![
      (handler_ref, "closeRef"),
      (leaf.clone(), "leaf"),
      (sibling, "sibling"),
      (parent, "parent"),
      (system.resolve_actor_ref(&root.with_child("user")), "user"),
      (system_child.clone(), "systemChild"),
      (system_guardian, "system"),
      (system.resolve_actor_ref(&root), "root"),
    ];
    let mut outside = ActorSystem::new(&format!("{name}Outside"), Arc::new(ChannelBoundary::new()));
    let recorder = outside.function_ref("recorder", {
      let log = log.clone();
      let labels = labels.clone();
      move |_: &ActorRef, message: Message| {
        if let Some(terminated) = message.downcast_ref::<Terminated>() {
          let label = labels.iter().find(|(target, _)| target == terminated.target()).map_or("unknown", |(_, l)| l);
          log.push(label);
        }
      }
    });
    for (target, _) in &labels {
      system.watch(&recorder, target);
    }
    system.run_until_idle();
    assert!(log.entries().is_empty(), "nothing has ended yet: {:?}", log.entries());
    Self { system, _outside: outside, log, leaf, system_child, hooks }
  }

  fn hook(&self, action: &str) -> &ActorRef {
    let name = action.split('"').nth(1).unwrap_or_else(|| panic!("no hook named in {action}"));
    &self.hooks.get(name).unwrap_or_else(|| panic!("no hook {name}")).0
  }

  /// Drives one input of the model. Returns false for an action the system
  /// takes by itself.
  fn drive(&mut self, action: &str) -> bool {
    match action {
      | "request(Individual)" => {
        self.system.stop(&self.leaf);
        self.system.run_until_idle();
      },
      | "request(System)" => {
        self.system.terminate();
      },
      | _ if action.starts_with("registerHook(") => {
        self.hook(action).tell("register", self.system.dead_letters());
        self.system.run_until_idle();
      },
      | _ if action.starts_with("hookDieBeforeUser(") => {
        let hook = self.hook(action).clone();
        self.system.stop(&hook);
        self.system.run_until_idle();
      },
      | _ if action.starts_with("hookFinish(") => {
        self.hook(action).tell("release", self.system.dead_letters());
        self.system.run_until_idle();
      },
      | "stopSystemChild" => {
        self.system.stop(&self.system_child);
        self.system.run_until_idle();
      },
      | "init" | "postStop" | "closeRef" | "enterSgTerminating" | "completeSgHooks" => return false,
      | _ if action.starts_with("finish(") => return false,
      | _ => panic!("unknown system termination action {action}"),
    }
    true
  }

  fn observe(&self) -> Observed {
    Observed {
      log: self.log.entries(),
      notified: self
        .hooks
        .iter()
        .map(|(name, (_, notified))| (name.clone(), *notified.lock().expect("the count")))
        .filter(|&(_, count)| count > 0)
        .collect(),
      terminated: self.system.is_terminated(),
    }
  }
}

fn is_input(action: &str) -> bool {
  action.starts_with("request(")
    || action.starts_with("registerHook(")
    || action.starts_with("hookDieBeforeUser(")
    || action.starts_with("hookFinish(")
    || action == "stopSystemChild"
}

/// Replays one run and returns the first point where the system and the model
/// differ.
fn replay(run: &str, steps: &[Step]) -> Result<(), Box<Difference>> {
  let mut world = World::new(run);
  // The hooks the system guardian tells when it starts to terminate.
  let mut notified = BTreeMap::new();
  for (index, step) in steps.iter().enumerate() {
    let driven = world.drive(&step.action);
    assert_eq!(driven, is_input(&step.action), "{run}: {} is an input exactly when it is driven", step.action);
    if step.action == "enterSgTerminating" && step.sg_phase == "terminating" {
      notified = step.hooks.iter().map(|hook| (hook.clone(), 1)).collect();
    }
    let quiet = steps.get(index + 1).is_none_or(|next| is_input(&next.action));
    if quiet {
      let model = Observed {
        log: step.log.clone(),
        notified: notified.clone(),
        terminated: step.log.iter().any(|e| e == "root"),
      };
      let system = world.observe();
      let fields = model.differing(&system);
      if !fields.is_empty() {
        return Err(Box::new(Difference { state: index, action: step.action.clone(), fields, model, system }));
      }
    }
  }
  Ok(())
}

#[test]
fn system_termination_runs_replay_on_the_system() {
  let runs = Traces::load(include_str!("system_termination_traces.json")).runs();
  assert_eq!(runs.len(), 6, "every replayed run is in the fixture");
  for (run, steps) in runs {
    replay(run, &steps).unwrap_or_else(|difference| panic!("{run}, {difference}"));
  }
}

/// Checks that the system rejects each run of a broken copy at the end of
/// `action`, in exactly `fields`.
fn assert_rejects(fixture: &str, expected: &[(&str, &str, &[&str])]) {
  let runs = Traces::load(fixture).runs();
  assert_eq!(runs.len(), expected.len(), "the fixture holds the expected runs");
  for ((run, steps), &(expected_run, action, fields)) in runs.into_iter().zip(expected) {
    assert_eq!(run, expected_run);
    let difference = replay(run, &steps).expect_err("the system rejects the copy's run");
    assert_eq!((difference.action.as_str(), difference.fields.as_slice()), (action, fields), "{run}, {difference}");
  }
}

// Negative control: a copy of the spec whose `postStop` no longer reaches the
// function ref. The real system tells the ref from `post_stop`, so it rejects
// every run of that copy.
#[test]
fn system_termination_replay_rejects_the_no_handler_mutant() {
  let mutant = Traces::load(include_str!("system_termination_no_handler_traces.json"));
  let runs = mutant.runs();
  assert_eq!(runs.len(), 6);
  for (run, steps) in runs {
    let difference = replay(run, &steps).expect_err("the system rejects the mutant's run");
    assert_eq!(difference.fields, ["log"], "{run} differs in the handler: {difference}");
  }
}

// Negative control (#271): a copy whose system termination ends the actors
// without their `postStop`.
#[test]
fn system_termination_replay_rejects_the_no_post_stop_mutant() {
  assert_rejects(
    include_str!("system_termination_no_post_stop_traces.json"),
    &[("ordinaryTest", "finish(\"root\")", &["log"]), ("terminationHooksTest", "enterSgTerminating", &["log"])],
  );
}

// Negative control (#481): a copy whose system guardian stops once /user has
// ended, without telling or waiting for the termination hooks.
#[test]
fn system_termination_replay_rejects_the_no_wait_mutant() {
  assert_rejects(
    include_str!("system_termination_no_wait_traces.json"),
    &[("terminationHooksTest", "finish(\"root\")", &["log", "notified", "terminated"])],
  );
}

// Negative control (#481): a copy whose system guardian keeps a hook that
// stopped before /user ended, and so waits for it and never stops.
#[test]
fn system_termination_replay_rejects_the_dead_hook_kept_mutant() {
  assert_rejects(
    include_str!("system_termination_dead_hook_kept_traces.json"),
    &[("hookDiedBeforeUserTest", "enterSgTerminating", &["log", "notified", "terminated"])],
  );
}

// Negative control (#634): a copy whose system guardian stops its child while
// it waits for a hook, so the system ends without the hook's answer.
#[test]
fn system_termination_replay_rejects_the_stop_child_while_waiting_mutant() {
  assert_rejects(
    include_str!("system_termination_stop_child_while_waiting_traces.json"),
    &[("stopChildWhileWaitingTest", "finish(\"root\")", &["log", "terminated"])],
  );
}
