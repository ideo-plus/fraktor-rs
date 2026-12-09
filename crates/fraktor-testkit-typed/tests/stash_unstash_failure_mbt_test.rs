// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Replays the runs of crates/fraktor-actor-typed/specs/stash_unstash_failure.qnt
// on a typed actor in a running system (#1713). The rows drive the actor: each
// behavior reads the next row to learn whether to unstash, return a behavior
// or fail, and an unstash takes as many messages as the run hands to that
// unstash. The replay then compares, row by row, the behaviors that handled
// the messages and the behavior that got PostStop. The fixtures come from
// scripts/quint_fixtures/stash_unstash_failure.py.

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
  stash::StashBuffer,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Observed {
  handlers: Vec<u32>,
  #[serde(rename = "postStop")]
  post_stop: u32,
  #[serde(rename = "preRestart")]
  pre_restart: u32,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  frames: Vec<u32>,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  actor: Observed,
}

#[derive(Clone)]
struct Script {
  rows: Arc<Vec<Row>>,
  cursor: Arc<AtomicUsize>,
  handlers: Arc<Mutex<Vec<u32>>>,
  stash: StashBuffer<u32>,
  signal: ActorRef<(bool, u32)>,
}

impl Script {
  fn peek(&self) -> Option<&Row> {
    self.rows.get(self.cursor.load(Ordering::SeqCst))
  }

  fn advance(&self) -> &Row {
    &self.rows[self.cursor.fetch_add(1, Ordering::SeqCst)]
  }

  // The messages the run hands to the unstash of the row at `at`: the
  // `handle` rows at its depth until it finishes.
  fn messages_of(&self, at: usize) -> usize {
    let depth = self.rows[at].frames.len();
    self.rows[at + 1..]
      .iter()
      .take_while(|row| row.frames.len() >= depth)
      .filter(|row| row.action == "handle" && row.frames.len() == depth)
      .count()
  }

  fn behavior(&self, id: u32) -> Behavior<u32> {
    let script = self.clone();
    let signal_probe = self.signal.clone();
    Behaviors::try_receive_with_signal(
      move |context, _: u32| script.handle(id, context),
      move |_, signal| {
        match signal {
          | Signal::PostStop => signal_probe.tell((false, id)),
          | Signal::PreRestart => signal_probe.tell((true, id)),
          | _ => {},
        }
        Ok(Behaviors::same())
      },
    )
  }

  fn handle(&self, id: u32, context: &mut dyn ActorContext<u32>) -> Result<Behavior<u32>, ActorError> {
    if self.peek().is_some_and(|row| row.action == "handle") {
      self.advance();
      self.handlers.lock().expect("handlers").push(id);
    }
    loop {
      let Some(row) = self.peek() else {
        return Ok(Behaviors::same());
      };
      match row.action.as_str() {
        | "unstash" => {
          let at = self.cursor.load(Ordering::SeqCst);
          let row = self.advance();
          let unstashing = self.behavior(*row.frames.last().expect("the new unstash"));
          let outermost = row.frames.len() == 1;
          let result = self.stash.try_unstash(context, unstashing, self.messages_of(at), |message| message)?;
          assert_eq!(self.advance().action, "finishUnstash", "the unstash returns where the run finishes it");
          if outermost {
            return Ok(result);
          }
        },
        | "handled(true)" => {
          let row = self.advance();
          return Ok(self.behavior(*row.frames.last().expect("the unstash in progress")));
        },
        | "handled(false)" => {
          self.advance();
          return Ok(Behaviors::same());
        },
        | "crash" | "crashRestart" => {
          self.advance();
          panic!("the run fails here");
        },
        | "failError" | "failErrorRestart" => {
          self.advance();
          return Err(ActorError::custom("the run fails with ActorError"));
        },
        | other => panic!("unmapped Quint action {other}"),
      }
    }
  }
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs
    .into_iter()
    .map(|(run, rows)| (run, serde_json::from_value(rows).expect("each row carries the observed fields")))
    .collect()
}

fn replay(rows: Vec<Row>) -> Result<(), Box<Diverged>> {
  assert_eq!(rows.first().map(|row| row.action.as_str()), Some("init"), "the run starts with init");
  let restart = match rows.last().map(|row| row.action.as_str()) {
    | Some("crash" | "failError") => false,
    | Some("crashRestart" | "failErrorRestart") => true,
    | other => panic!("the run must end with crash/crashRestart/failError/failErrorRestart, got {other:?}"),
  };
  let kit = ActorTestKit::new("StashUnstashFailureMbt");
  let probe = kit.create_test_probe::<(bool, u32)>();
  let stash = StashBuffer::new(rows.len());
  let messages = rows.iter().filter(|row| row.action == "handle").count();
  for message in 0..messages {
    stash.stash(u32::try_from(message).expect("a few messages"));
  }
  let script = Script {
    rows: Arc::new(rows),
    cursor: Arc::new(AtomicUsize::new(1)),
    handlers: Arc::new(Mutex::new(Vec::new())),
    stash,
    signal: probe.actor_ref().clone(),
  };
  let actor = if restart {
    kit.system().system_actor_of(script.behavior(1), "restarting").expect("the system takes the restarting actor")
  } else {
    kit.spawn(script.behavior(1))
  };
  actor.tell(u32::MAX);
  actor.tell(u32::MAX);
  let (is_pre_restart, signaled_id) = probe.receive_message();
  let (post_stop, pre_restart) = if is_pre_restart { (0, signaled_id) } else { (signaled_id, 0) };
  let handlers = script.handlers.lock().expect("handlers").clone();
  let mut handled = 0;
  let mut crashed = false;
  for row in script.rows.iter() {
    handled += usize::from(row.action == "handle");
    crashed |= matches!(row.action.as_str(), "crash" | "crashRestart" | "failError" | "failErrorRestart");
    let actor = Observed {
      handlers: handlers[..handled.min(handlers.len())].to_vec(),
      post_stop: if crashed { post_stop } else { 0 },
      pre_restart: if crashed { pre_restart } else { 0 },
    };
    if actor != row.state {
      return Err(Box::new(Diverged { step: row.action.clone(), model: row.state.clone(), actor }));
    }
  }
  Ok(())
}

#[test]
fn stash_unstash_failure_replays_the_selected_runs() {
  let runs = runs(include_str!("stash_unstash_failure_traces.json"));
  assert_eq!(runs.len(), 10, "every run of the fixture is replayed");
  for (run, rows) in runs {
    if let Err(diverged) = replay(rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

// Replays a named run of a broken model's fixture, which must part from the
// actor at its failure, and hands both sides of that step to `parted`.
fn rejects(json: &str, run: &str, failure_step: &str, parted: impl Fn(&Observed, &Observed) -> bool) {
  let runs = runs(json);
  let (_, rows) = runs.into_iter().find(|(name, _)| name == run).expect("the broken run is present in the fixture");
  match replay(rows).map_err(|diverged| *diverged) {
    | Err(Diverged { step, model, actor }) if step == failure_step && parted(&model, &actor) => {},
    | Ok(()) => panic!("{run}: the actor follows the broken model"),
    | Err(diverged) => panic!("{run}: the replay must part at {failure_step}: {diverged:?}"),
  }
}

// Before #1713 the actor sent PostStop to the behavior it ran when the
// delivery began. The actor sends it to the behavior that failed.
#[test]
fn stash_unstash_failure_rejects_post_stop_to_the_behavior_the_delivery_began_with() {
  rejects(
    include_str!("stash_unstash_failure_ignores_the_kept_behavior_traces.json"),
    "failWhileUnstashingTest",
    "crash",
    |model, actor| model.post_stop == 1 && actor.post_stop == 4 && actor.pre_restart == 0,
  );
}

// Under restart supervision, the actor sends PreRestart to the behavior that
// failed while unstashing, not the behavior the delivery began with (#1906).
#[test]
fn stash_unstash_failure_rejects_pre_restart_to_the_behavior_the_delivery_began_with() {
  rejects(
    include_str!("stash_unstash_failure_ignores_the_kept_behavior_traces.json"),
    "failWhileUnstashingRestartTest",
    "crashRestart",
    |model, actor| model.pre_restart == 1 && actor.pre_restart == 4 && actor.post_stop == 0,
  );
}

// The broken stash keeps the behavior of every unstash, so a failure in a
// nested unstash reaches the innermost behavior. The actor sends PostStop to
// the outermost one, as Pekko's wrapped `UnstashException` does.
#[test]
fn stash_unstash_failure_rejects_post_stop_to_the_innermost_behavior() {
  rejects(
    include_str!("stash_unstash_failure_keeps_the_innermost_traces.json"),
    "failInNestedUnstashTest",
    "crash",
    |model, actor| model.post_stop == 3 && actor.post_stop == 2 && actor.pre_restart == 0,
  );
}

// Under restart supervision, a failure in a nested unstash sends PreRestart to
// the outermost behavior, not the innermost one (#1906).
#[test]
fn stash_unstash_failure_rejects_pre_restart_to_the_innermost_behavior() {
  rejects(
    include_str!("stash_unstash_failure_keeps_the_innermost_traces.json"),
    "failInNestedUnstashRestartTest",
    "crashRestart",
    |model, actor| model.pre_restart == 3 && actor.pre_restart == 2 && actor.post_stop == 0,
  );
}

// #2195: forgetting `kept` when `try_unstash` returns `Err(ActorError)` must
// diverge from the real actor, which keeps the active unstashed behavior.
#[test]
fn stash_unstash_failure_rejects_error_forgetting_kept_behavior() {
  rejects(
    include_str!("stash_unstash_failure_forgets_kept_on_error_traces.json"),
    "failByErrorWhileUnstashingTest",
    "failError",
    |model, actor| model.post_stop == 1 && actor.post_stop == 4 && actor.pre_restart == 0,
  );
  rejects(
    include_str!("stash_unstash_failure_forgets_kept_on_error_traces.json"),
    "failByErrorWhileUnstashingRestartTest",
    "failErrorRestart",
    |model, actor| model.pre_restart == 1 && actor.pre_restart == 4 && actor.post_stop == 0,
  );
}
