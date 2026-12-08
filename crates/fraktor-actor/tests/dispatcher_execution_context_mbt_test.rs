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

//! Replays `crates/fraktor-actor/specs/dispatcher_execution_context.qnt` traces
//! (written by `scripts/quint_fixtures/dispatcher_execution_context.py`) against
//! a real [`ActorSystem`] and its [`ActorSystem::execution_context`] (#1913).

use std::num::NonZeroUsize;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{CondvarSignalFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution};
use serde::Deserialize;
use std::any::Any;

const WAIT: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
  executor_mode: String,
  shut_down: bool,
  caller_blocked: bool,
  caller_panicked: bool,
  last_log_source: String,
  last_log_message: String,
  last_ran_off_caller: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  #[serde(default)]
  pool_executes_off_caller_and_catches_panic_test: Vec<State>,
  #[serde(default)]
  retry_once_accepts_and_double_rejection_panics_test: Vec<State>,
  #[serde(default)]
  shutdown_causes_double_rejection_test: Vec<State>,
  #[serde(default)]
  inline_mode_runs_and_catches_panic_test: Vec<State>,
}

impl Traces {
  fn runs(self) -> Vec<(&'static str, Vec<State>)> {
    [
      ("poolExecutesOffCallerAndCatchesPanicTest", self.pool_executes_off_caller_and_catches_panic_test),
      ("retryOnceAcceptsAndDoubleRejectionPanicsTest", self.retry_once_accepts_and_double_rejection_panics_test),
      ("shutdownCausesDoubleRejectionTest", self.shutdown_causes_double_rejection_test),
      ("inlineModeRunsAndCatchesPanicTest", self.inline_mode_runs_and_catches_panic_test),
    ]
    .into_iter()
    .filter(|(_, states)| !states.is_empty())
    .collect()
  }
}

fn traces(fixture: &str) -> Traces {
  itf::from_str::<Traces>(fixture).expect("decode dispatcher_execution_context traces")
}

struct InlineOnlyBoundary {
  inner: ChannelBoundary,
}

impl ShardBoundary for InlineOnlyBoundary {
  fn post(&self, envelope: Envelope) {
    self.inner.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.inner.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.inner.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.inner.has_pending()
  }

  fn close(&self) {
    self.inner.close();
  }
}

struct ArmableFactory {
  inner: ThreadPoolExecutorFactory,
  refusals: Arc<AtomicUsize>,
}

struct ArmableExecutor {
  inner: Box<dyn DispatcherExecutor>,
  refusals: Arc<AtomicUsize>,
}

impl DispatcherExecutorFactory for ArmableFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ArmableExecutor { inner: self.inner.create(name), refusals: Arc::clone(&self.refusals) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ArmableExecutor { inner: self.inner.create_pinned(name), refusals: Arc::clone(&self.refusals) })
  }
}

impl DispatcherExecutor for ArmableExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution> {
    let remaining = self.refusals.load(Ordering::Acquire);
    if remaining > 0 {
      self.refusals.fetch_sub(1, Ordering::AcqRel);
      return Err(RejectedExecution::new(task));
    }
    self.inner.execute(task)
  }

  fn shutdown(&self) {
    self.inner.shutdown();
  }
}

struct ErrorChannelSink {
  tx: mpsc::Sender<(String, String)>,
}

impl EventSink for ErrorChannelSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      let _ = self.tx.send((event.log_source().to_string(), event.message().to_string()));
    }
  }

  fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
    self
  }
}

struct Harness {
  system: ActorSystem,
  refusals: Arc<AtomicUsize>,
  errors: mpsc::Receiver<(String, String)>,
  shut_down: bool,
  caller_blocked: bool,
  caller_panicked: bool,
  last_log_source: String,
  last_log_message: String,
  last_ran_off_caller: bool,
}

impl Harness {
  fn new(mode: &str) -> Self {
    let refusals = Arc::new(AtomicUsize::new(0));
    let system = if mode == "inline" {
      ActorSystem::new("mbt-ec-inline", Arc::new(InlineOnlyBoundary { inner: ChannelBoundary::new() }))
    } else {
      let factory = Arc::new(ArmableFactory {
        inner: ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()),
        refusals: Arc::clone(&refusals),
      });
      let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
      let setup = ActorSystemSetup::empty()
        .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
        .with_setup(dispatchers);
      ActorSystem::with_setup("mbt-ec-pool", Arc::new(ChannelBoundary::new()), setup)
    };
    let (tx, rx) = mpsc::channel();
    system.set_event_sink(Arc::new(ErrorChannelSink { tx }));
    Self {
      system,
      refusals,
      errors: rx,
      shut_down: false,
      caller_blocked: false,
      caller_panicked: false,
      last_log_source: String::new(),
      last_log_message: String::new(),
      last_ran_off_caller: false,
    }
  }

  fn step(&mut self, action: &str, mode: &str) {
    if action == "init" {
      return;
    }
    if action == "setMode(\"inline\")" {
      *self = Self::new("inline");
      return;
    }
    if let Some(rest) = action.strip_prefix("armRejections(").and_then(|s| s.strip_suffix(')')) {
      let count: usize = rest.parse().expect("rejection count");
      self.refusals.store(count, Ordering::Release);
      self.caller_blocked = false;
      self.caller_panicked = false;
      return;
    }
    if action == "shutdown" {
      let terminated = self.system.terminate_and_run();
      assert!(terminated.is_completed(), "system terminated");
      self.shut_down = true;
      self.caller_blocked = false;
      self.caller_panicked = false;
      self.last_log_source.clear();
      self.last_log_message.clear();
      return;
    }
    if action == "reportFailure" {
      self.system.execution_context().report_failure(Some("report-failure"));
      let (source, message) = self.errors.recv_timeout(WAIT).expect("reportFailure emits Error");
      self.caller_blocked = false;
      self.caller_panicked = false;
      self.last_log_source = source;
      self.last_log_message = message;
      return;
    }
    if let Some(panics) = action.strip_prefix("executeTask(").and_then(|s| s.strip_suffix(')')) {
      let should_panic = panics == "true";
      let caller = thread::current().id();
      let (ran_tx, ran_rx) = mpsc::channel();
      let exec = self.system.execution_context();
      let call_result = panic::catch_unwind(AssertUnwindSafe(move || {
        exec.execute(Box::new(move || {
          let _ = ran_tx.send(thread::current().id());
          assert!(!should_panic, "task-panic");
        }));
      }));
      self.caller_blocked = false;
      match call_result {
        | Err(_) => {
          self.caller_panicked = true;
          self.last_ran_off_caller = false;
          let (source, message) = self.errors.recv_timeout(WAIT).expect("double rejection emits Error");
          self.last_log_source = source;
          self.last_log_message = message;
        },
        | Ok(()) => {
          self.caller_panicked = false;
          let worker = ran_rx.recv_timeout(WAIT).expect("task ran");
          self.last_ran_off_caller = worker != caller;
          if should_panic {
            let (source, message) = self.errors.recv_timeout(WAIT).expect("task panic emits Error");
            self.last_log_source = source;
            self.last_log_message = message;
          } else {
            self.last_log_source.clear();
            self.last_log_message.clear();
          }
        },
      }
      if mode == "inline" {
        assert!(!self.last_ran_off_caller);
      }
      return;
    }
    panic!("unexpected action: {action}");
  }

  fn check(&self, expected: &State) -> Result<(), String> {
    if self.shut_down != expected.shut_down {
      return Err(format!("shutDown: got {}, expected {}", self.shut_down, expected.shut_down));
    }
    if self.caller_blocked != expected.caller_blocked {
      return Err(format!("callerBlocked: got {}, expected {}", self.caller_blocked, expected.caller_blocked));
    }
    if self.caller_panicked != expected.caller_panicked {
      return Err(format!("callerPanicked: got {}, expected {}", self.caller_panicked, expected.caller_panicked));
    }
    if self.last_log_source != expected.last_log_source {
      return Err(format!("lastLogSource: got {:?}, expected {:?}", self.last_log_source, expected.last_log_source));
    }
    if self.last_log_message != expected.last_log_message {
      return Err(format!("lastLogMessage: got {:?}, expected {:?}", self.last_log_message, expected.last_log_message));
    }
    if self.last_ran_off_caller != expected.last_ran_off_caller {
      return Err(format!(
        "lastRanOffCaller: got {}, expected {}",
        self.last_ran_off_caller, expected.last_ran_off_caller
      ));
    }
    Ok(())
  }
}

fn replay(states: &[State]) -> Result<(), String> {
  let mut harness = Harness::new("pool");
  for (step_index, state) in states.iter().enumerate() {
    harness.step(&state.action, &state.executor_mode);
    harness.check(state).map_err(|err| format!("step {step_index} ({}): {err}", state.action))?;
  }
  drop(harness.system.terminate_and_run());
  Ok(())
}

#[test]
fn dispatcher_execution_context_replays_every_run_of_the_spec() {
  for (run, states) in traces(include_str!("dispatcher_execution_context_traces.json")).runs() {
    if let Err(err) = replay(&states) {
      panic!("run {run} diverged: {err}");
    }
  }
}

#[test]
fn dispatcher_execution_context_rejects_each_mutant() {
  let mutants = [
    ("panic_propagates_to_caller", include_str!("dispatcher_execution_context_panic_propagates_to_caller_traces.json")),
    (
      "report_failure_uses_dispatcher_id",
      include_str!("dispatcher_execution_context_report_failure_uses_dispatcher_id_traces.json"),
    ),
    ("pool_runs_inline_on_caller", include_str!("dispatcher_execution_context_pool_runs_inline_on_caller_traces.json")),
  ];
  for (name, fixture) in mutants {
    let mut rejected = false;
    for (_run, states) in traces(fixture).runs() {
      if replay(&states).is_err() {
        rejected = true;
      }
    }
    assert!(rejected, "mutant {name} was not rejected by the replay");
  }
}
