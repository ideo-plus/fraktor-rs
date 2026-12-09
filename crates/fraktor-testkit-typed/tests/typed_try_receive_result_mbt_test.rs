// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the runs of `crates/fraktor-actor-typed/specs/typed_try_receive_result.qnt`
//! directly against real `fraktor-actor-typed` behaviors, interceptors, and
//! `ActorAdapter` (#2195).

use std::sync::{
  atomic::{AtomicBool, Ordering},
  Arc,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  behavior::{Behavior, BehaviorInterceptor, Behaviors, ReceiveTarget, Signal, SignalTarget},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::BehaviorTestKit};
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  phase: String,
  start_failed: bool,
  receive_failed: bool,
  signal_err: bool,
  propagated_err: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  actor: Observed,
}

struct ForwardingInterceptor;

impl<T: 'static> BehaviorInterceptor<T> for ForwardingInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: T,
    target: &ReceiveTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    target.apply(ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: &Signal,
    target: &SignalTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    target.apply(ctx, signal)
  }
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("fixture decodes");
  runs.into_iter().map(|(run, rows)| (run, serde_json::from_value(rows).expect("rows decode"))).collect()
}

fn replay(rows: Vec<Row>) -> Result<(), Box<Diverged>> {
  assert_eq!(rows.first().map(|r| r.action.as_str()), Some("init"));
  let fail_on_post_stop = rows.iter().any(|r| r.action == "postStopErr");
  let fail_on_pre_restart = rows.iter().any(|r| r.action == "preRestartErr");

  let mut state = Observed {
    phase: String::from("Deferred"),
    start_failed: false,
    receive_failed: false,
    signal_err: false,
    propagated_err: false,
  };
  let mut stub = BehaviorTestKit::new(Behaviors::ignore::<&'static str>());
  let mut active_behavior: Option<Behavior<&'static str>> = None;

  for row in &rows {
    match row.action.as_str() {
      | "init" => {},
      | "startOk" => {
        let post_err = fail_on_post_stop;
        let restart_err = fail_on_pre_restart;
        let deferred = Behaviors::intercept(
          || ForwardingInterceptor,
          Behaviors::try_setup::<&'static str, _>(move |_ctx| {
            Ok(Behaviors::try_receive_with_signal(
              move |_ctx, msg| {
                if msg == "err" {
                  Err(ActorError::custom("receive_err"))
                } else {
                  Ok(Behaviors::same())
                }
              },
              move |_ctx, signal| match signal {
                | Signal::PostStop if post_err => Err(ActorError::custom("post_stop_err")),
                | Signal::PreRestart if restart_err => Err(ActorError::custom("pre_restart_err")),
                | _ => Ok(Behaviors::same()),
              },
            ))
          }),
        );
        let started = deferred.start(stub.context_mut()).expect("startOk succeeds");
        active_behavior = Some(started);
        state.phase = String::from("Running");
      },
      | "startErr" => {
        let deferred = Behaviors::intercept(
          || ForwardingInterceptor,
          Behaviors::try_setup::<&'static str, _>(|_ctx| Err(ActorError::custom("start_err"))),
        );
        let outcome = deferred.start(stub.context_mut());
        assert!(outcome.is_err(), "startErr must return Err(ActorError)");
        state.phase = String::from("Stopped");
        state.start_failed = true;
        state.propagated_err = true;
      },
      | "receiveOk" => {
        let current = active_behavior.as_ref().expect("started behavior");
        let next = current.interpret_message(stub.context_mut(), "ok").expect("receiveOk succeeds");
        let canonical = next.canonicalize(current, stub.context_mut()).expect("canonicalize succeeds");
        active_behavior = Some(canonical);
      },
      | "receiveErr" => {
        let current = active_behavior.as_ref().expect("started behavior");
        let outcome = current.interpret_message(stub.context_mut(), "err");
        state.receive_failed = true;
        state.propagated_err = outcome.is_err();
      },
      | "postStopOk" | "postStopErr" | "preRestartErr" => {
        let is_restart = row.action == "preRestartErr";
        let signal = if is_restart { Signal::PreRestart } else { Signal::PostStop };
        let current = active_behavior.as_ref().expect("started behavior");
        let sig_outcome = current.interpret_signal(stub.context_mut(), &signal);

        // Drive real ActorAdapter in ActorTestKit to verify Stopped transition on signal error.
        let adapter_saw_signal = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&adapter_saw_signal);
        let err_on_stop = row.action == "postStopErr";
        let err_on_restart = row.action == "preRestartErr";
        let mut kit = ActorTestKit::new("TypedTryReceiveMbtAdapter");
        let behavior = Behaviors::intercept(
          || ForwardingInterceptor,
          Behaviors::try_receive_with_signal(
            move |_ctx, _msg: &'static str| Err(ActorError::custom("adapter_receive_err")),
            move |_ctx, sig| match sig {
              | Signal::PostStop => {
                flag.store(true, Ordering::SeqCst);
                if err_on_stop {
                  Err(ActorError::custom("adapter_post_stop_err"))
                } else {
                  Ok(Behaviors::same())
                }
              },
              | Signal::PreRestart => {
                flag.store(true, Ordering::SeqCst);
                if err_on_restart {
                  Err(ActorError::custom("adapter_pre_restart_err"))
                } else {
                  Ok(Behaviors::same())
                }
              },
              | _ => Ok(Behaviors::same()),
            },
          ),
        );
        let actor = if is_restart {
          kit.system().system_actor_of(behavior, "restarting-mbt").expect("system actor")
        } else {
          kit.spawn(behavior)
        };
        let probe = kit.create_test_probe::<()>();
        actor.tell("trigger");
        if !is_restart {
          probe.expect_terminated(&actor);
        } else {
          kit.system().classic().downgrade().run_until_idle();
        }
        assert!(adapter_saw_signal.load(Ordering::SeqCst), "ActorAdapter must deliver lifecycle signal");
        kit.shutdown_test_kit();

        active_behavior = Some(Behaviors::stopped());
        state.phase = String::from("Stopped");
        if sig_outcome.is_err() {
          state.signal_err = true;
          state.propagated_err = true;
        }
      },
      | other => panic!("unmapped Quint action: {other}"),
    }

    if state != row.state {
      return Err(Box::new(Diverged { step: row.action.clone(), model: row.state.clone(), actor: state }));
    }
  }

  Ok(())
}

#[test]
fn typed_try_receive_result_replays_selected_runs() {
  let runs = runs(include_str!("typed_try_receive_result_traces.json"));
  assert_eq!(runs.len(), 4, "all 4 positive runs must be replayed");
  for (name, rows) in runs {
    if let Err(diverged) = replay(rows) {
      panic!("{name}: {diverged:?}");
    }
  }
}

#[test]
fn typed_try_receive_result_rejects_signal_err_leaving_behavior_alive() {
  let runs = runs(include_str!("typed_try_receive_result_signal_err_leaves_behavior_alive_traces.json"));
  assert!(!runs.is_empty());
  for (name, rows) in runs {
    match replay(rows).map_err(|d| *d) {
      | Err(Diverged { step, model, actor })
        if matches!(step.as_str(), "postStopErr" | "preRestartErr")
          && model.phase == "Running"
          && actor.phase == "Stopped" => {},
      | other => panic!("{name}: expected divergence at signal error step, got {other:?}"),
    }
  }
}

#[test]
fn typed_try_receive_result_rejects_swallowed_receive_err() {
  let runs = runs(include_str!("typed_try_receive_result_receive_err_swallowed_as_same_traces.json"));
  assert!(!runs.is_empty());
  for (name, rows) in runs {
    match replay(rows).map_err(|d| *d) {
      | Err(Diverged { step, model, actor }) if step == "receiveErr" && !model.propagated_err && actor.propagated_err =>
        {},
      | other => panic!("{name}: expected divergence at receiveErr, got {other:?}"),
    }
  }
}
