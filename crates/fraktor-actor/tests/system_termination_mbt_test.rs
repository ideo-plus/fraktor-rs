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
// leaf, `request(System)` ends the system, `request(SystemFailure)` and
// `request(RootFailure)` send `Kill` to `/system` and to the root guardian, the
// hook actions register, stop, or release a termination hook,
// `stopSystemChild` stops the child of `/system` through `ActorSystem::stop`,
// and `registerCallback` registers a termination callback. Everything else the
// model does (`postStop`, `closeRef`, `finish`, the phases of the system
// guardian, the callbacks and the completion of `whenTerminated`) is the
// system's own work, so the replay compares the model with the system wherever
// the system has nothing left to do: before each input and at the end of the
// run.
//
// The log records the leaf's `post_stop_with_context`, its function ref's
// handler, and termination notices from a watcher in a second system. Each
// termination callback records its name, a refused registration records
// `refused:` and the name, and a waker records `whenTerminated` on completion.
// The replay also checks which hooks have stopped, how many `TerminationHook`
// messages reached each hook, and the system's completion and outcome.
// The sources in Pekko v2.0.0 are the ones `system_termination_test.rs`
// names: `FaultHandling.scala:180-266` and `ActorRefProvider.scala:346-377`.
//
// The negative controls replay the runs of the broken copies of the spec that
// `scripts/quint_run_fixtures.py` writes (#882), and check where the system
// rejects each one.

use core::future::Future;
use core::pin::Pin;
use core::task::Context;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::task::{Wake, Waker};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, FunctionRef, Kill, Props, RegisterTerminationHook, Terminated, TerminationHook,
  TerminationHookDone,
};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::supervision::SupervisorStrategy;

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
  hooks: BTreeSet<String>,
  dead: BTreeSet<String>,
  sg_phase: String,
  outcome: String,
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
  hook_died_while_waiting_test: Vec<Step>,
  duplicate_hook_registration_test: Vec<Step>,
  stop_child_while_waiting_test: Vec<Step>,
  system_failure_test: Vec<Step>,
  root_failure_test: Vec<Step>,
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
      ("hookDiedWhileWaitingTest", self.hook_died_while_waiting_test),
      ("duplicateHookRegistrationTest", self.duplicate_hook_registration_test),
      ("stopChildWhileWaitingTest", self.stop_child_while_waiting_test),
      ("systemFailureTest", self.system_failure_test),
      ("rootFailureTest", self.root_failure_test),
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
  stopped_hooks: BTreeSet<String>,
  terminated: bool,
  outcome: Option<&'static str>,
}

impl Observed {
  fn differing(&self, other: &Self) -> Vec<&'static str> {
    [
      ("log", self.log != other.log),
      ("notified", self.notified != other.notified),
      ("stopped_hooks", self.stopped_hooks != other.stopped_hooks),
      ("terminated", self.terminated != other.terminated),
      ("outcome", self.outcome != other.outcome),
    ]
    .into_iter()
    .filter_map(|(field, differs)| differs.then_some(field))
    .collect()
  }

  fn count(&self, event: &str) -> usize {
    self.log.iter().filter(|entry| entry.as_str() == event).count()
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

/// Records `whenTerminated` in the log when the system's end completes.
struct CompletionWaker(Log);

impl Wake for CompletionWaker {
  fn wake(self: Arc<Self>) {
    self.0.push("whenTerminated");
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
    let waker = Waker::from(Arc::new(CompletionWaker(log.clone())));
    let mut end = system.when_terminated();
    assert!(Pin::new(&mut end).poll(&mut Context::from_waker(&waker)).is_pending());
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
      | "request(SystemFailure)" | "request(RootFailure)" => {
        let root = self.system.dead_letters().path().parent();
        let guardian = if action == "request(RootFailure)" { root } else { root.with_child("system") };
        self.system.actor_selection(&guardian).tell(Kill, self.system.dead_letters());
        self.system.run_until_idle();
      },
      | _ if action.starts_with("registerCallback(") => {
        let name = action.split('"').nth(1).unwrap_or_else(|| panic!("no callback named in {action}")).to_string();
        let log = self.log.clone();
        let entry = name.clone();
        if self.system.register_on_termination(move || log.push(entry)).is_err() {
          self.log.push(format!("refused:{name}"));
        }
      },
      | _ if action.starts_with("registerHook(") => {
        self.hook(action).tell("register", self.system.dead_letters());
        self.system.run_until_idle();
      },
      | _ if action.starts_with("hookDieBeforeUser(") || action.starts_with("hookDieWhileWaiting(") => {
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
      | "init"
      | "postStop"
      | "closeRef"
      | "enterSgTerminating"
      | "completeSgHooks"
      | "runCallbacks"
      | "completeWhenTerminated" => return false,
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
      stopped_hooks: self
        .hooks
        .iter()
        .filter(|(_, (hook, _))| self.system.is_actor_terminated(hook))
        .map(|(name, _)| name.clone())
        .collect(),
      terminated: self.system.is_terminated(),
      outcome: self.system.when_terminated().result().map(|outcome| if outcome.is_ok() { "ok" } else { "failed" }),
    }
  }
}

fn is_input(action: &str) -> bool {
  action.starts_with("request(")
    || action.starts_with("registerHook(")
    || action.starts_with("hookDieBeforeUser(")
    || action.starts_with("hookDieWhileWaiting(")
    || action.starts_with("hookFinish(")
    || action == "stopSystemChild"
    || action.starts_with("registerCallback(")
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
      notified = step.hooks.difference(&step.dead).map(|hook| (hook.clone(), 1)).collect();
    }
    let quiet = steps.get(index + 1).is_none_or(|next| is_input(&next.action));
    if quiet {
      let model = Observed {
        log: step.log.clone(),
        notified: notified.clone(),
        stopped_hooks: step.dead.clone(),
        terminated: step.log.iter().any(|e| e == "root"),
        outcome: match step.outcome.as_str() {
          | "" => None,
          | "ok" => Some("ok"),
          | "failed" => Some("failed"),
          | other => panic!("unknown outcome {other}"),
        },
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
  assert_eq!(runs.len(), 9, "every replayed run is in the fixture");
  let differences: Vec<_> = runs
    .into_iter()
    .filter_map(|(run, steps)| replay(run, &steps).err().map(|difference| format!("{run}, {difference}")))
    .collect();
  assert!(differences.is_empty(), "{}", differences.join("\n"));
}

/// Checks that the system rejects each run of a broken copy at the end of
/// `action`, in exactly `fields`.
fn assert_rejects(fixture: &str, expected: &[(&str, &str, &[&str])]) {
  assert_rejects_with(fixture, expected, |_, _| {});
}

fn assert_rejects_with(fixture: &str, expected: &[(&str, &str, &[&str])], check: impl Fn(&str, &Difference)) {
  let runs = Traces::load(fixture).runs();
  assert_eq!(runs.len(), expected.len(), "the fixture holds the expected runs");
  for ((run, steps), &(expected_run, action, fields)) in runs.into_iter().zip(expected) {
    assert_eq!(run, expected_run);
    let difference = replay(run, &steps).expect_err("the system rejects the copy's run");
    check(run, &difference);
    assert_eq!((difference.action.as_str(), difference.fields.as_slice()), (action, fields), "{run}, {difference}");
  }
}

fn assert_log_counts(run: &str, difference: &Difference, events: &[&str], model_count: usize) {
  for &event in events {
    assert_eq!(
      (difference.model.count(event), difference.system.count(event)),
      (model_count, 1),
      "{run}: {event} counts (model, system) at {difference}"
    );
  }
}

// Negative control: a copy of the spec whose `postStop` no longer reaches the
// function ref. The real system tells the ref from `post_stop`, so it rejects
// every run of that copy.
#[test]
fn system_termination_replay_rejects_the_no_handler_mutant() {
  let mutant = Traces::load(include_str!("system_termination_no_handler_traces.json"));
  let runs = mutant.runs();
  assert_eq!(runs.len(), 9);
  for (run, steps) in runs {
    let difference = replay(run, &steps).expect_err("the system rejects the mutant's run");
    assert_log_counts(run, &difference, &["handler"], 0);
    assert_eq!(difference.fields, ["log"], "{run} differs in the handler: {difference}");
  }
}

// Negative control (#271): a copy whose system termination ends the actors
// without their `postStop`.
#[test]
fn system_termination_replay_rejects_the_no_post_stop_mutant() {
  assert_rejects_with(
    include_str!("system_termination_no_post_stop_traces.json"),
    &[("ordinaryTest", "completeWhenTerminated", &["log"]), ("terminationHooksTest", "enterSgTerminating", &["log"])],
    |run, difference| assert_log_counts(run, difference, &["postStop", "handler"], 0),
  );
}

// Negative control (#481): a copy whose system guardian stops once /user has
// ended, without telling or waiting for the termination hooks.
#[test]
fn system_termination_replay_rejects_the_no_wait_mutant() {
  assert_rejects(
    include_str!("system_termination_no_wait_traces.json"),
    &[(
      "terminationHooksTest",
      "completeWhenTerminated",
      &["log", "notified", "stopped_hooks", "terminated", "outcome"],
    )],
  );
}

// Negative control (#481): a copy whose system guardian keeps a hook that
// stopped before /user ended, and so waits for it and never stops.
#[test]
fn system_termination_replay_rejects_the_dead_hook_kept_mutant() {
  assert_rejects_with(
    include_str!("system_termination_dead_hook_kept_traces.json"),
    &[("hookDiedBeforeUserTest", "hookFinish(\"hookB\")", &["log", "stopped_hooks", "terminated", "outcome"])],
    |run, difference| {
      assert_eq!(difference.system.notified, BTreeMap::from([("hookB".to_owned(), 1)]), "{run}, {difference}");
      assert!(difference.system.terminated && !difference.model.terminated, "{run}, {difference}");
    },
  );
}

// Negative control (#936): a copy whose system guardian ignores a hook that
// stops while it waits for the hooks, and so waits for it and never stops.
#[test]
fn system_termination_replay_rejects_the_dead_hook_ignored_while_waiting_mutant() {
  assert_rejects_with(
    include_str!("system_termination_dead_hook_ignored_while_waiting_traces.json"),
    &[(
      "hookDiedWhileWaitingTest",
      "hookDieWhileWaiting(\"hookB\")",
      &["log", "stopped_hooks", "terminated", "outcome"],
    )],
    |run, difference| {
      assert_eq!(
        difference.system.notified,
        BTreeMap::from([("hookA".to_owned(), 1), ("hookB".to_owned(), 1)]),
        "{run}, {difference}"
      );
      assert!(difference.system.terminated && !difference.model.terminated, "{run}, {difference}");
    },
  );
}

// Negative control (#634): a copy whose system guardian stops its child while
// it waits for a hook, so the system ends without the hook's answer.
#[test]
fn system_termination_replay_rejects_the_stop_child_while_waiting_mutant() {
  assert_rejects(
    include_str!("system_termination_stop_child_while_waiting_traces.json"),
    &[("stopChildWhileWaitingTest", "completeWhenTerminated", &["log", "stopped_hooks", "terminated", "outcome"])],
  );
}

// Negative control (#408): a copy whose `whenTerminated` completes normally
// after the root guardian failed.
#[test]
fn system_termination_replay_rejects_the_root_failure_succeeds_mutant() {
  assert_rejects(
    include_str!("system_termination_root_failure_succeeds_traces.json"),
    &[("rootFailureTest", "completeWhenTerminated", &["outcome"])],
  );
}

// Negative control (#409): a copy that stops /user before /system when the
// root guardian or /system fails.
#[test]
fn system_termination_replay_rejects_the_user_first_on_failure_mutant() {
  assert_rejects(
    include_str!("system_termination_user_first_on_failure_traces.json"),
    &[
      ("systemFailureTest", "completeWhenTerminated", &["log"]),
      ("rootFailureTest", "completeWhenTerminated", &["log"]),
    ],
  );
}

// Negative control (#480): a copy that runs the termination callbacks in the
// order they were registered.
#[test]
fn system_termination_replay_rejects_the_callbacks_in_registration_order_mutant() {
  assert_rejects(
    include_str!("system_termination_callbacks_in_registration_order_traces.json"),
    &[("ordinaryTest", "completeWhenTerminated", &["log"])],
  );
}

// Negative control (#480): a copy that runs the termination callbacks twice.
#[test]
fn system_termination_replay_rejects_the_callbacks_twice_mutant() {
  assert_rejects_with(
    include_str!("system_termination_callbacks_twice_traces.json"),
    &[("ordinaryTest", "completeWhenTerminated", &["log"])],
    |run, difference| assert_log_counts(run, difference, &["cbA", "cbB"], 2),
  );
}

// Negative control (#480): a copy whose `whenTerminated` completes before the
// termination callbacks run.
#[test]
fn system_termination_replay_rejects_the_completes_before_callbacks_mutant() {
  assert_rejects(
    include_str!("system_termination_completes_before_callbacks_traces.json"),
    &[("ordinaryTest", "runCallbacks", &["log"])],
  );
}
