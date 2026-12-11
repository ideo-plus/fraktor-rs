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

//! Replays CircuitBreakersRegistry and allowlist transitions from the Quint fixture.

use core::any::type_name;
use core::error::Error;
use core::fmt;
use core::future::{pending, ready, Future};
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::ExtensionId;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  CircuitBreaker, CircuitBreakerCall, CircuitBreakerConfig, CircuitBreakerError, CircuitBreakerException,
  CircuitBreakerSettings, CircuitBreakersConfig, CircuitBreakersRegistryId, WeakCircuitBreaker,
};
use fraktor_actor_kernel::kernel::routing::TimeoutException;
use fraktor_actor_port::Clock;
use itf::from_str;
use serde::Deserialize;

struct ManualBoundary(ChannelBoundary);

impl ShardBoundary for ManualBoundary {
  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }
}

#[derive(Default)]
struct ReplayClock(AtomicU64);

impl Clock for ReplayClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::Acquire))
  }
}

#[derive(Debug)]
struct Allowed;

#[derive(Debug)]
struct Other;

impl fmt::Display for Allowed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("allowed")
  }
}

impl Error for Allowed {}

impl fmt::Display for Other {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("other")
  }
}

impl Error for Other {}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ConfigSnapshot {
  max_failures: u32,
  call_millis: u64,
  reset_millis: u64,
  max_reset_millis: u64,
  backoff_tenths: u32,
  random_tenths: u32,
}

impl From<CircuitBreakerSettings> for ConfigSnapshot {
  fn from(settings: CircuitBreakerSettings) -> Self {
    Self {
      max_failures: settings.max_failures(),
      call_millis: settings.call_timeout().as_millis() as u64,
      reset_millis: settings.reset_timeout().as_millis() as u64,
      max_reset_millis: settings.max_reset_timeout().as_millis() as u64,
      backoff_tenths: (settings.exponential_backoff_factor() * 10.0) as u32,
      random_tenths: (settings.random_factor() * 10.0) as u32,
    }
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Notices {
  succeeded: bool,
  failed: bool,
  timed_out: bool,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Snapshot {
  phase: String,
  failures: u32,
  returned: String,
  notices: Notices,
  settings: ConfigSnapshot,
  pending: isize,
  dropped: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  registry: Snapshot,
}

struct System {
  system: ActorSystem,
  clock: Arc<ReplayClock>,
}

impl System {
  fn new(name: &str, config: CircuitBreakersConfig) -> Self {
    let setup = ActorSystemSetup::empty().with_setup(config);
    let system = ActorSystem::with_setup(name, Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
    let clock = Arc::new(ReplayClock::default());
    system.set_clock(clock.clone());
    Self { system, clock }
  }

  fn advance(&mut self, delay: Duration) {
    self.system.run_until_idle();
    self.clock.0.fetch_add(delay.as_millis() as u64 + 20, Ordering::Release);
    self.system.run_until_idle();
  }
}

type Call = CircuitBreakerCall<(), CircuitBreakerException>;

struct Replay {
  systems: [System; 2],
  breakers: [Option<CircuitBreaker>; 4],
  notices: [Arc<Mutex<Notices>>; 4],
  pending_key: Option<usize>,
  pending: Option<Call>,
}

impl Replay {
  fn new() -> Self {
    let default = CircuitBreakerConfig {
      max_failures: Some(2),
      call_timeout: Some(Duration::from_millis(90)),
      reset_timeout: Some(Duration::from_millis(250)),
      max_reset_timeout: Some(Duration::from_millis(500)),
      exponential_backoff: Some(2.0),
      random_factor: Some(0.2),
      exception_allowlist: Some([CircuitBreakerException::TIMEOUT_CLASS.into()].into()),
    };
    let identified = CircuitBreakerConfig {
      max_failures: Some(1),
      call_timeout: Some(Duration::from_micros(100_750)),
      reset_timeout: Some(Duration::from_millis(200)),
      exponential_backoff: Some(1.0),
      random_factor: Some(0.0),
      exception_allowlist: Some([type_name::<Allowed>().into()].into()),
      ..CircuitBreakerConfig::default()
    };
    let zero = CircuitBreakerConfig {
      call_timeout: Some(Duration::ZERO),
      exception_allowlist: Some([type_name::<Allowed>().into()].into()),
      ..CircuitBreakerConfig::default()
    };
    let first =
      CircuitBreakersConfig::default().with_section("default", default).with_section("identified", identified);
    let second = CircuitBreakersConfig::default().with_section("zero", zero);
    Self {
      systems: [System::new("CircuitBreakerRegistryA", first), System::new("CircuitBreakerRegistryB", second)],
      breakers: Default::default(),
      notices: Default::default(),
      pending_key: None,
      pending: None,
    }
  }

  fn lookup(&mut self, key: usize) {
    let name = ["identified", "unconfigured", "identified", "zero"][key];
    let breaker = CircuitBreaker::lookup(name, &mut self.systems[key / 2].system).unwrap();
    if self.breakers[key].is_none() {
      let success = self.notices[key].clone();
      let failure = self.notices[key].clone();
      let timeout = self.notices[key].clone();
      breaker
        .on_call_success(move |_| success.lock().unwrap().succeeded = true)
        .on_call_failure(move |_| failure.lock().unwrap().failed = true)
        .on_call_timeout(move |_| timeout.lock().unwrap().timed_out = true);
    }
    self.breakers[key] = Some(breaker);
  }

  fn breaker(&self, key: usize) -> &CircuitBreaker {
    self.breakers[key].as_ref().expect("the trace looks the breaker up first")
  }

  fn call(&self, key: usize, kind: &str, custom: bool) -> &'static str {
    let body = || ready(body_result(kind));
    let breaker = self.breaker(key);
    let call = if custom {
      breaker.call_with_circuit_breaker_defining_failure(body, Result::is_err)
    } else {
      breaker.call_with_circuit_breaker(body)
    };
    returned(ready_result(call))
  }

  fn reset(&mut self, key: usize) {
    let delay = self.breaker(key).settings().reset_timeout();
    self.systems[key / 2].advance(delay);
  }

  fn start_pending(&mut self, key: usize) {
    self.pending_key = Some(key);
    self.pending = Some(self.breaker(key).call_with_circuit_breaker(pending));
  }

  fn fire_timeout(&mut self, key: usize) -> &'static str {
    let delay = self.breaker(key).settings().call_timeout();
    self.systems[key / 2].advance(delay);
    self.pending_key = None;
    self.pending.take().map_or("none", |call| returned(ready_result(call)))
  }

  fn snapshot(&self, key: usize, returned: &str) -> Snapshot {
    let breaker = self.breaker(key);
    let phase = if breaker.is_closed() {
      "closed"
    } else if breaker.is_open() {
      "open"
    } else {
      "half-open"
    };
    Snapshot {
      phase: phase.into(),
      failures: breaker.current_failure_count(),
      returned: returned.into(),
      notices: *self.notices[key].lock().unwrap(),
      settings: breaker.settings().into(),
      pending: self.pending_key.map_or(-1, |key| key as isize),
      dropped: self.pending_key.is_some() && self.pending.is_none(),
    }
  }

  fn step(&mut self, action: &str) -> Snapshot {
    let (name, args) = action.split_once('(').map_or((action, ""), |(name, args)| (name, args.trim_end_matches(')')));
    let mut args = args.split(", ");
    let key = args.next().and_then(|arg| arg.parse().ok()).or(self.pending_key).expect("action identifies a breaker");
    *self.notices[key].lock().unwrap() = Notices::default();
    let result = match name {
      | "lookup" => {
        self.lookup(key);
        "none"
      },
      | "call" => self.call(key, args.next().unwrap().trim_matches('"'), args.next() == Some("true")),
      | "resetTimerElapsed" => {
        self.reset(key);
        "none"
      },
      | "startPending" => {
        self.start_pending(key);
        "none"
      },
      | "dropPending" => {
        drop(self.pending.take());
        "none"
      },
      | "fireCallTimeout" => self.fire_timeout(key),
      | _ => panic!("unrecognised Quint action {action}"),
    };
    self.snapshot(key, result)
  }
}

fn body_result(kind: &str) -> Result<(), CircuitBreakerException> {
  Err(match kind {
    | "ok" => return Ok(()),
    | "allowed" => CircuitBreakerException::new(Allowed),
    | "other" => CircuitBreakerException::new(Other),
    | "body-timeout" => CircuitBreakerException::new(TimeoutException::new("body deadline")),
    | "completion" => CircuitBreakerException::completion(Some(CircuitBreakerException::new(Allowed))),
    | "no-cause" => CircuitBreakerException::completion(None),
    | "nested" => CircuitBreakerException::completion(Some(CircuitBreakerException::completion(Some(
      CircuitBreakerException::new(Allowed),
    )))),
    | _ => panic!("unrecognised Quint call result {kind}"),
  })
}

fn ready_result<T>(future: impl Future<Output = T>) -> T {
  match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(result) => result,
    | Poll::Pending => panic!("the modeled call did not settle"),
  }
}

fn returned(result: Result<(), CircuitBreakerError<CircuitBreakerException>>) -> &'static str {
  match result {
    | Ok(()) => "ok",
    | Err(CircuitBreakerError::Failed(_)) => "failed",
    | Err(CircuitBreakerError::Timeout(_)) => "timeout",
    | Err(CircuitBreakerError::Open(_)) => "refused",
    | Err(CircuitBreakerError::Unscheduled(error)) => panic!("scheduler refused the modeled call: {error:?}"),
  }
}

#[derive(Debug, PartialEq)]
struct ReplayMismatch<'a> {
  action: &'a str,
  expected: &'a Snapshot,
  actual: Box<Snapshot>,
}

fn replay(rows: &[Row]) -> Result<(), ReplayMismatch<'_>> {
  let mut replay = Replay::new();
  for row in rows.iter().skip(1) {
    let actual = replay.step(&row.action);
    if actual != row.registry {
      return Err(ReplayMismatch { action: &row.action, expected: &row.registry, actual: Box::new(actual) });
    }
  }
  Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  #[serde(default)]
  same_id_same_system_test: Vec<Row>,
  #[serde(default)]
  exception_allowlist_test: Vec<Row>,
  #[serde(default)]
  dropped_call_still_times_out_test: Vec<Row>,
}

fn traces(fixture: &str) -> Runs {
  from_str(fixture).expect("decode the circuit breaker registry traces")
}

#[test]
fn circuit_breaker_registry_matches_quint_spec() {
  let runs = traces(include_str!("circuit_breaker_registry_traces.json"));
  for (name, steps) in [
    ("sameIdSameSystemTest", runs.same_id_same_system_test),
    ("exceptionAllowlistTest", runs.exception_allowlist_test),
    ("droppedCallStillTimesOutTest", runs.dropped_call_still_times_out_test),
  ] {
    assert!(!steps.is_empty(), "fixture has no steps for {name}");
    assert_eq!(replay(&steps), Ok(()), "{name}");
  }
}

#[test]
fn circuit_breaker_registry_rejects_quint_mutants() {
  let recreated = traces(include_str!("circuit_breaker_registry_recreates_entry_traces.json"));
  let ReplayMismatch { action, expected, actual } = replay(&recreated.same_id_same_system_test).unwrap_err();
  assert_eq!(action, "lookup(0)");
  assert_eq!((expected.phase.as_str(), actual.phase.as_str()), ("closed", "open"));

  let counted = traces(include_str!("circuit_breaker_registry_counts_allowed_traces.json"));
  let ReplayMismatch { action, expected, actual } = replay(&counted.exception_allowlist_test).unwrap_err();
  assert_eq!(action, "call(0, \"allowed\", false)");
  assert_eq!((expected.phase.as_str(), actual.phase.as_str()), ("open", "closed"));
  assert_eq!((expected.notices.succeeded, actual.notices.succeeded), (false, true));
}

#[test]
fn extension_owns_the_breaker_and_weak_listener_can_reenter() {
  let mut system = System::new("CircuitBreakerLifetime", CircuitBreakersConfig::default());
  let breaker = CircuitBreaker::lookup("one", &mut system.system).unwrap();
  let extension = CircuitBreakersRegistryId.get(&mut system.system).unwrap();
  let same_extension = CircuitBreakersRegistryId.get(&mut system.system).unwrap();
  assert!(Arc::ptr_eq(&extension, &same_extension));
  drop((extension, same_extension));

  let weak = breaker.downgrade();
  let listener = breaker.downgrade();
  let reentered = Arc::new(AtomicBool::new(false));
  let checked = reentered.clone();
  breaker.on_call_success(move |_| {
    listener.upgrade().unwrap().fail();
    checked.store(true, Ordering::Release);
  });
  assert_eq!(breaker.call_with_sync_circuit_breaker(|| Ok::<_, Allowed>(42)).unwrap(), 42);
  assert!(reentered.load(Ordering::Acquire));
  drop(breaker);
  assert!(weak.upgrade().is_some());
  drop(system);
  assert!(weak.upgrade().is_none());
}

struct ReenterOnDrop(WeakCircuitBreaker);

impl Drop for ReenterOnDrop {
  fn drop(&mut self) {
    if let Some(breaker) = self.0.upgrade() {
      breaker.fail();
    }
  }
}

#[test]
fn registry_teardown_allows_a_listener_drop_to_reenter_a_breaker() {
  let mut system = System::new("CircuitBreakerDropReentry", CircuitBreakersConfig::default());
  let companion = CircuitBreaker::lookup("companion", &mut system.system).unwrap();
  let breaker = CircuitBreaker::lookup("with-listener", &mut system.system).unwrap();
  let listener = ReenterOnDrop(companion.downgrade());
  breaker.on_call_success(move |_| assert!(listener.0.upgrade().is_some()));

  drop(breaker);
  assert_eq!(companion.current_failure_count(), 0);
  drop(system);
  assert_eq!(companion.current_failure_count(), 1);
}

#[test]
fn explicit_empty_allowlist_and_builder_copies_use_effective_settings() {
  let config = CircuitBreakersConfig::default()
    .with_section(
      "default",
      CircuitBreakerConfig {
        max_failures: Some(1),
        exception_allowlist: Some([type_name::<Allowed>().into()].into()),
        ..CircuitBreakerConfig::default()
      },
    )
    .with_section(
      "strict",
      CircuitBreakerConfig { exception_allowlist: Some(Default::default()), ..CircuitBreakerConfig::default() },
    );
  let mut system = System::new("CircuitBreakerDefaults", config);
  let default = CircuitBreaker::lookup("default", &mut system.system).unwrap();
  let strict = CircuitBreaker::lookup("strict", &mut system.system).unwrap();
  let copy = default.with_random_factor(0.0).with_exponential_backoff(Duration::from_secs(60));

  for breaker in [&default, &copy, &strict] {
    assert!(matches!(
      breaker.call_with_sync_circuit_breaker(|| Err::<(), _>(Allowed)),
      Err(CircuitBreakerError::Failed(Allowed))
    ));
  }
  assert!(default.is_closed());
  assert!(copy.is_closed());
  assert!(strict.is_open());
}

#[test]
fn completion_exposes_its_concrete_cause() {
  let completion = CircuitBreakerException::completion(Some(CircuitBreakerException::new(Allowed)));
  assert!(completion.source().unwrap().is::<Allowed>());
  let nested = CircuitBreakerException::completion(Some(completion));
  assert!(nested.source().unwrap().is::<CircuitBreakerException>());
  assert!(CircuitBreakerException::completion(None).source().is_none());
}
