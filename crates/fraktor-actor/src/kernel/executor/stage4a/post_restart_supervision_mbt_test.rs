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

//! Replays runs of `specs/post_restart_supervision.qnt` on a parent and its
//! child (#739).
//!
//! The traces come from `tests/post_restart_supervision_traces.json`, written
//! by `scripts/quint_run_fixtures.py`; each state keeps the action that led to
//! it. The run's actions script the system: each `parentHandles(choice)` is
//! the next answer of the parent's decider (`Default` is the default decider,
//! `InlinePanic` panics in the decider), and each `runRecreate(ok, prePanics)`
//! says whether the next restart's `pre_restart` panics and its `post_restart`
//! fails. `receiveFailure` and `receiveUserMessage` are the inputs: the child
//! is told a message it fails on, or one it answers. The rest
//! (`handleResume`, `handleTerminate`) is the system's own work.
//!
//! The replay compares the model with the system before each input and at the
//! end of the run: the instances whose `pre_restart`, `post_restart`, and
//! final `post_stop` ran, the current instance (0 once the child has ended),
//! whether the child ran a user message, how many times it ended, and how many
//! times the parent's decider was asked.
//!
//! Replayed are the runs from `init` whose failures the parent decides at
//! once. Not replayed are the runs that leave a failure undecided while the
//! child goes on (`aCauselessResumeForAFatalInstanceOnlyUnsuspendsTest`; the
//! real parent decides each failure as it arrives), and the runs from
//! `initG2`, `initWithOldFailure`, and `initWithoutInstance`, whose starting
//! states this replay does not build.
//!
//! Negative controls: the same runs, with `init` in one of the model's broken
//! modes (`ClearsFatalOnSuccess`, `OverwritesFatalOnFailure`, `SkipsFinalHook`,
//! `ResumesFatalWithoutRestart`), must not replay.

use alloc::{
  collections::VecDeque,
  string::{String, ToString},
  vec::Vec,
};
use core::sync::atomic::{AtomicUsize, Ordering};

use serde::{de::IgnoredAny, Deserialize};

use super::with_catcher;
use crate::kernel::{
  actor::{Actor, ActorContext, Props},
  actor_ref::ActorRef,
  message::Message,
  supervision::{Directive, SupervisorStrategy},
  sync::Arc,
};

#[derive(Debug, Deserialize)]
struct Step {
  action: String,
  w: World,
}

#[derive(Debug, Deserialize)]
struct World {
  child: ModelChild,
  parent: ModelParent,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelChild {
  instance: i64,
  pre_hooks: Vec<i64>,
  post_hooks: Vec<i64>,
  stop_hooks: Vec<i64>,
  ran_user_message: bool,
  terminated: i64,
}

#[derive(Debug, Deserialize)]
struct ModelParent {
  decisions: Vec<IgnoredAny>,
}

// Written by scripts/quint_run_fixtures.py. A mutant's fixture holds only
// some of the runs.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", default)]
#[derive(Default)]
struct Traces {
  the_default_parent_stops_the_installed_instance_test: Vec<Step>,
  custom_restart_uses_the_same_uid_and_skips_the_failed_instance_hook_test: Vec<Step>,
  retry_budget_exhaustion_stops_the_current_instance_test: Vec<Step>,
  fatal_survives_success_and_next_receive_failure_test: Vec<Step>,
  pre_restart_panic_does_not_set_fatal_test: Vec<Step>,
  inline_panic_resumes_fatal_child_with_the_child_failure_as_cause_test: Vec<Step>,
  caused_resume_for_a_nonfatal_instance_only_unsuspends_test: Vec<Step>,
}

impl Traces {
  fn load(text: &str) -> Self {
    itf::from_str(text).expect("decode the post restart supervision traces")
  }

  fn runs(self) -> Vec<(&'static str, Vec<Step>)> {
    [
      ("theDefaultParentStopsTheInstalledInstanceTest", self.the_default_parent_stops_the_installed_instance_test),
      (
        "customRestartUsesTheSameUidAndSkipsTheFailedInstanceHookTest",
        self.custom_restart_uses_the_same_uid_and_skips_the_failed_instance_hook_test,
      ),
      (
        "retryBudgetExhaustionStopsTheCurrentInstanceTest",
        self.retry_budget_exhaustion_stops_the_current_instance_test,
      ),
      ("fatalSurvivesSuccessAndNextReceiveFailureTest", self.fatal_survives_success_and_next_receive_failure_test),
      ("preRestartPanicDoesNotSetFatalTest", self.pre_restart_panic_does_not_set_fatal_test),
      (
        "inlinePanicResumesFatalChildWithTheChildFailureAsCauseTest",
        self.inline_panic_resumes_fatal_child_with_the_child_failure_as_cause_test,
      ),
      (
        "causedResumeForANonfatalInstanceOnlyUnsuspendsTest",
        self.caused_resume_for_a_nonfatal_instance_only_unsuspends_test,
      ),
    ]
    .into_iter()
    .filter(|(_, steps)| !steps.is_empty())
    .collect()
  }
}

/// What the replay compares.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
  instance: i64,
  pre_hooks: Vec<i64>,
  post_hooks: Vec<i64>,
  stop_hooks: Vec<i64>,
  ran_user_message: bool,
  terminated: i64,
  decisions: usize,
}

impl Observed {
  fn of_model(world: &World) -> Self {
    let child = &world.child;
    Self {
      instance: child.instance,
      pre_hooks: child.pre_hooks.clone(),
      post_hooks: child.post_hooks.clone(),
      stop_hooks: child.stop_hooks.clone(),
      ran_user_message: child.ran_user_message,
      terminated: child.terminated,
      decisions: world.parent.decisions.len(),
    }
  }
}

#[derive(Clone, Copy, Debug)]
enum Choice {
  Default,
  CustomRestart,
  CustomStop,
  InlinePanic,
}

/// What the run's actions script, and what the child and the parent record.
#[derive(Default)]
struct Script {
  choices: VecDeque<Choice>,
  // (ok, prePanics) of each restart, in order.
  restarts: VecDeque<(bool, bool)>,
  pre_hooks: Vec<i64>,
  post_hooks: Vec<i64>,
  stop_hooks: Vec<i64>,
  ran_user_message: bool,
  decisions: usize,
}

type Shared = Arc<std::sync::Mutex<Script>>;

impl Script {
  fn of(run: &str, steps: &[Step]) -> Self {
    let mut script = Self::default();
    for step in steps {
      match step.action.as_str() {
        | "parentHandles(Default)" => script.choices.push_back(Choice::Default),
        | "parentHandles(CustomRestart)" => script.choices.push_back(Choice::CustomRestart),
        | "parentHandles(CustomStop)" => script.choices.push_back(Choice::CustomStop),
        | "parentHandles(InlinePanic)" => script.choices.push_back(Choice::InlinePanic),
        | "runRecreate(true, false)" => script.restarts.push_back((true, false)),
        | "runRecreate(false, false)" => script.restarts.push_back((false, false)),
        | "runRecreate(true, true)" => script.restarts.push_back((true, true)),
        | "init" | "receiveFailure" | "receiveUserMessage" | "handleResume" | "handleTerminate" => {},
        | other => panic!("{run}: the replay does not know the action {other}"),
      }
    }
    script
  }
}

fn is_input(action: &str) -> bool {
  matches!(action, "receiveFailure" | "receiveUserMessage")
}

/// The child of the model: fails on `fail`, answers `ping`, and records its
/// hooks by its instance number.
struct Child {
  instance: i64,
  shared: Shared,
}

impl Actor for Child {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if message == "fail" {
      panic!("receive failed");
    }
    self.shared.lock().unwrap().ran_user_message = true;
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &(dyn core::any::Any + Send),
    _message: Option<&Message>,
  ) {
    let panics = {
      let mut script = self.shared.lock().unwrap();
      script.pre_hooks.push(self.instance);
      script.restarts.front().is_some_and(|&(_, pre_panics)| pre_panics)
    };
    assert!(!panics, "pre_restart failed");
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>) {
    let ok = {
      let mut script = self.shared.lock().unwrap();
      script.post_hooks.push(self.instance);
      script.restarts.pop_front().is_none_or(|(ok, _)| ok)
    };
    assert!(ok, "post_restart failed");
  }

  fn post_stop(&mut self) {
    self.shared.lock().unwrap().stop_hooks.push(self.instance);
  }
}

/// Replays one run and returns the first point where the system and the model
/// differ.
fn replay(run: &str, steps: &[Step]) -> Result<(), String> {
  let mut system = with_catcher(run);
  let shared: Shared = Arc::new(std::sync::Mutex::new(Script::of(run, steps)));
  let creations = Arc::new(AtomicUsize::new(0));
  let decider = {
    let shared = shared.clone();
    move |child: &ActorRef, failure| {
      let choice = {
        let mut script = shared.lock().unwrap();
        script.decisions += 1;
        script.choices.pop_front()
      };
      match choice {
        | Some(Choice::Default) => SupervisorStrategy::default_decider(child, failure),
        | Some(Choice::CustomRestart) => Directive::Restart,
        | Some(Choice::CustomStop) | None => Directive::Stop,
        | Some(Choice::InlinePanic) => panic!("the decider panicked"),
      }
    }
  };
  let parent = system.function_ref("parent", |_: &ActorRef, _: Message| {});
  let child = system.downgrade().spawn_child(
    &parent,
    Props::new({
      let (shared, creations) = (shared.clone(), creations.clone());
      move || Child {
        instance: i64::try_from(creations.fetch_add(1, Ordering::SeqCst) + 1).expect("a small instance number"),
        shared: shared.clone(),
      }
    }),
    Some("child"),
    SupervisorStrategy::one_for_one(3).with_decider(decider),
  );
  system.run_until_idle();

  for (index, step) in steps.iter().enumerate() {
    match step.action.as_str() {
      | "receiveFailure" => child.tell("fail", child.clone()),
      | "receiveUserMessage" => child.tell("ping", child.clone()),
      | _ => {},
    }
    if is_input(&step.action) {
      system.run_until_idle();
    }
    if steps.get(index + 1).is_some_and(|next| !is_input(&next.action)) {
      continue;
    }
    let terminated = system.is_actor_terminated(&child);
    let observed = {
      let script = shared.lock().unwrap();
      Observed {
        instance: if terminated {
          0
        } else {
          i64::try_from(creations.load(Ordering::SeqCst)).expect("a small instance number")
        },
        pre_hooks: script.pre_hooks.clone(),
        post_hooks: script.post_hooks.clone(),
        stop_hooks: script.stop_hooks.clone(),
        ran_user_message: script.ran_user_message,
        terminated: i64::from(terminated),
        decisions: script.decisions,
      }
    };
    let expected = Observed::of_model(&step.w);
    if observed != expected {
      return Err(std::format!("{run}, state {index} after {}: model {expected:?}, system {observed:?}", step.action));
    }
  }
  Ok(())
}

#[test]
fn post_restart_supervision_runs_replay_on_the_system() {
  let runs = Traces::load(include_str!("../../../../tests/post_restart_supervision_traces.json")).runs();
  assert_eq!(runs.len(), 7, "every replayed run is in the fixture");
  for (run, steps) in runs {
    replay(run, &steps).unwrap_or_else(|difference| panic!("{difference}"));
  }
  for (run, steps) in
    Traces::load(include_str!("../../../../tests/post_restart_supervision_skips_final_hook_traces.json")).runs()
  {
    replay(run, &steps).unwrap_or_else(|difference| panic!("{difference}"));
  }
}

#[test]
fn post_restart_supervision_replay_rejects_each_broken_mode() {
  for (mode, text) in [
    ("ClearsFatalOnSuccess", include_str!("../../../../tests/post_restart_supervision_clears_fatal_traces.json")),
    (
      "OverwritesFatalOnFailure",
      include_str!("../../../../tests/post_restart_supervision_overwrites_fatal_traces.json"),
    ),
    ("SkipsFinalHook", include_str!("../../../../tests/post_restart_supervision_skips_final_hook_traces.json")),
    (
      "ResumesFatalWithoutRestart",
      include_str!("../../../../tests/post_restart_supervision_resumes_fatal_without_restart_traces.json"),
    ),
  ] {
    let runs = Traces::load(text).runs();
    assert!(!runs.is_empty(), "{mode} has runs");
    for (run, steps) in runs {
      assert!(replay(run, &steps).is_err(), "the system replays {run} in the broken mode {mode}");
    }
  }
}
