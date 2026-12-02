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

// Regression tests for #393 (`FatalErrorSettings` and `ShardBoundary::exit_on_fatal_error`).
// Mirrors Pekko v2.0.0 `pekko.jvm-exit-on-fatal-error` (reference.conf:90,
// ActorSystem.scala:469,875-896, ConfigSpec.scala:60-61,
// DispatchFailureReportingSpec.scala:92-100).

use std::collections::VecDeque;
use std::fmt::Debug;
use std::panic::{self, AssertUnwindSafe};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor::kernel::actor_system::{ActorSystem, FatalErrorSettings, WeakActorSystem};
use fraktor_actor::kernel::executor::ShardBoundary;
use fraktor_actor::kernel::message::{Envelope, Message};
use fraktor_actor::kernel::setup::{ActorSystemSetup, Setup};
use fraktor_actor::kernel::supervision::{FailureCatcher, RunOutcome};

const SUBPROCESS_MODE_ENV: &str = "FRAKTOR_FATAL_ERROR_SUBPROCESS_MODE";

const fn expected_fatal_exit_code() -> i32 {
  if cfg!(windows) {
    -1
  } else {
    255
  }
}

struct RecordingBoundary {
  queue: Mutex<VecDeque<Envelope>>,
  open: Mutex<bool>,
  exit_count: Arc<AtomicUsize>,
}

impl RecordingBoundary {
  fn new(exit_count: Arc<AtomicUsize>) -> Self {
    Self { queue: Mutex::new(VecDeque::new()), open: Mutex::new(true), exit_count }
  }
}

impl ShardBoundary for RecordingBoundary {
  fn post(&self, envelope: Envelope) {
    let open = self.open.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if !*open {
      return;
    }
    self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).is_empty()
  }

  fn close(&self) {
    *self.open.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = false;
  }

  fn exit_on_fatal_error(&self) {
    self.exit_count.fetch_add(1, Ordering::SeqCst);
  }
}

struct NoOpExitBoundary {
  queue: Mutex<VecDeque<Envelope>>,
  open: Mutex<bool>,
}

impl NoOpExitBoundary {
  fn new() -> Self {
    Self { queue: Mutex::new(VecDeque::new()), open: Mutex::new(true) }
  }
}

impl ShardBoundary for NoOpExitBoundary {
  fn post(&self, envelope: Envelope) {
    let open = self.open.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if !*open {
      return;
    }
    self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).is_empty()
  }

  fn close(&self) {
    *self.open.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = false;
  }
}

struct PassThroughCatcher;

impl FailureCatcher for PassThroughCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    body();
    RunOutcome::Completed
  }
}

struct PanicsOnBoom {
  pings: Option<Arc<AtomicUsize>>,
}

impl PanicsOnBoom {
  fn new() -> Self {
    Self { pings: None }
  }

  fn with_pings(pings: Arc<AtomicUsize>) -> Self {
    Self { pings: Some(pings) }
  }
}

impl Actor for PanicsOnBoom {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<&str>().is_some_and(|text| *text == "boom") {
      panic!("fatal boom");
    }
    if message.downcast_ref::<&str>().is_some_and(|text| *text == "ping") {
      if let Some(pings) = &self.pings {
        pings.fetch_add(1, Ordering::SeqCst);
      }
    }
  }
}

fn assert_fatal_error_settings_traits<T: Setup + Copy + Clone + Send + Sync + Debug + PartialEq + Eq>() {}

// R1: Default values (`true`), `FatalErrorSettings::new(false)`, and lock-free read
// that remains safely readable after system termination.
#[test]
fn r1_defaults_and_lock_free_read_after_termination() {
  assert!(FatalErrorSettings::defaults().exit_on_fatal_error());
  assert_eq!(FatalErrorSettings::default(), FatalErrorSettings::defaults());
  assert!(FatalErrorSettings::new(true).exit_on_fatal_error());
  assert!(!FatalErrorSettings::new(false).exit_on_fatal_error());

  let mut default_system = ActorSystem::new("FatalDefault", Arc::new(ChannelBoundary::new()));
  assert!(default_system.exit_on_fatal_error());
  assert!(default_system.setup().get::<FatalErrorSettings>().is_none());
  default_system.terminate();
  assert!(default_system.is_terminated());
  assert!(default_system.exit_on_fatal_error());

  let off_setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
  let mut off_system = ActorSystem::with_setup("FatalOff", Arc::new(ChannelBoundary::new()), off_setup);
  assert!(!off_system.exit_on_fatal_error());
  assert_eq!(off_system.setup().get::<FatalErrorSettings>(), Some(&FatalErrorSettings::new(false)));
  off_system.terminate();
  assert!(off_system.is_terminated());
  assert!(!off_system.exit_on_fatal_error());
}

// R2: Custom ShardBoundary receives `exit_on_fatal_error` hook on uncaught panic
// when enabled (both default and explicit `FatalErrorSettings::new(true)`).
#[test]
fn r2_custom_boundary_exit_hook_called_when_enabled() {
  let default_count = Arc::new(AtomicUsize::new(0));
  let mut default_system =
    ActorSystem::new("FatalCustomDefault", Arc::new(RecordingBoundary::new(Arc::clone(&default_count))));
  let actor = default_system.actor_of(Props::new(PanicsOnBoom::new));
  default_system.run_until_idle();
  actor.tell("boom", default_system.dead_letters());

  let unwound = panic::catch_unwind(AssertUnwindSafe(|| {
    default_system.run_until_idle();
  }));
  assert!(unwound.is_err(), "uncaught actor panic must unwind without a catcher");
  assert_eq!(default_count.load(Ordering::SeqCst), 1);
  assert!(default_system.is_terminated());
  assert!(default_system.exit_on_fatal_error());

  let explicit_count = Arc::new(AtomicUsize::new(0));
  let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(true));
  let mut explicit_system =
    ActorSystem::with_setup("FatalCustomOn", Arc::new(RecordingBoundary::new(Arc::clone(&explicit_count))), setup);
  let explicit_actor = explicit_system.actor_of(Props::new(PanicsOnBoom::new));
  explicit_system.run_until_idle();
  explicit_actor.tell("boom", explicit_system.dead_letters());

  let explicit_unwound = panic::catch_unwind(AssertUnwindSafe(|| {
    explicit_system.run_until_idle();
  }));
  assert!(explicit_unwound.is_err(), "uncaught actor panic must unwind without a catcher");
  assert_eq!(explicit_count.load(Ordering::SeqCst), 1);
  assert!(explicit_system.is_terminated());
  assert!(explicit_system.exit_on_fatal_error());
}

// R3: Custom ShardBoundary does not invoke `exit_on_fatal_error` when disabled,
// and the next call converges the system to terminated state.
#[test]
fn r3_custom_boundary_exit_hook_not_called_when_disabled() {
  let exit_count = Arc::new(AtomicUsize::new(0));
  let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
  let mut system =
    ActorSystem::with_setup("FatalCustomOff", Arc::new(RecordingBoundary::new(Arc::clone(&exit_count))), setup);
  let actor = system.actor_of(Props::new(PanicsOnBoom::new));
  system.run_until_idle();
  actor.tell("boom", system.dead_letters());

  let unwound = panic::catch_unwind(AssertUnwindSafe(|| {
    system.run_until_idle();
  }));
  assert!(unwound.is_err(), "uncaught actor panic must unwind without a catcher");
  assert_eq!(exit_count.load(Ordering::SeqCst), 0);
  assert!(system.is_terminated());
  assert_eq!(exit_count.load(Ordering::SeqCst), 0);
  assert!(!system.exit_on_fatal_error());
}

// R4: Standard `ActorSystem::new` with `ChannelBoundary` catches normal actor panics
// via `UnwindCatcher` and continues running without exiting the process.
#[test]
fn r4_channel_boundary_default_supervises_normal_panic_without_exit() {
  let pings = Arc::new(AtomicUsize::new(0));
  let mut system = ActorSystem::new("FatalChannelDefault", Arc::new(ChannelBoundary::new()));
  assert!(system.exit_on_fatal_error());

  let actor_pings = Arc::clone(&pings);
  let actor = system.actor_of(Props::new(move || PanicsOnBoom::with_pings(Arc::clone(&actor_pings))));
  system.run_until_idle();

  actor.tell("boom", system.dead_letters());
  system.run_until_idle();
  assert!(!system.is_terminated());

  actor.tell("ping", system.dead_letters());
  system.run_until_idle();
  assert_eq!(pings.load(Ordering::SeqCst), 1);

  system.terminate();
}

// R5: `ActorSystem::without_failure_catcher` keeps existing compatibility by
// setting `FatalErrorSettings::new(false)` internally.
#[test]
fn r5_without_failure_catcher_disables_exit_on_fatal_error() {
  let mut system = ActorSystem::without_failure_catcher("FatalWithoutCatcher", Arc::new(ChannelBoundary::new()));
  assert!(!system.exit_on_fatal_error());

  let actor = system.actor_of(Props::new(PanicsOnBoom::new));
  system.run_until_idle();
  actor.tell("boom", system.dead_letters());

  let unwound = panic::catch_unwind(AssertUnwindSafe(|| {
    system.run_until_idle();
  }));
  assert!(unwound.is_err(), "without_failure_catcher must let actor panic unwind");
  assert!(system.is_terminated());
  assert!(!system.exit_on_fatal_error());
}

fn run_subprocess_mode(mode: &str) {
  match mode {
    | "on" => {
      let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(true));
      let mut system = ActorSystem::with_setup_and_failure_catcher(
        "FatalSubprocessOn",
        Arc::new(ChannelBoundary::new()),
        setup,
        Arc::new(PassThroughCatcher),
      );
      let actor = system.actor_of(Props::new(PanicsOnBoom::new));
      system.run_until_idle();
      actor.tell("boom", system.dead_letters());
      system.run_until_idle();
      panic!("ChannelBoundary::exit_on_fatal_error should have exited the process");
    },
    | "off" => {
      let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
      let mut system = ActorSystem::with_setup_and_failure_catcher(
        "FatalSubprocessOff",
        Arc::new(ChannelBoundary::new()),
        setup,
        Arc::new(PassThroughCatcher),
      );
      let actor = system.actor_of(Props::new(PanicsOnBoom::new));
      system.run_until_idle();
      actor.tell("boom", system.dead_letters());
      let unwound = panic::catch_unwind(AssertUnwindSafe(|| {
        system.run_until_idle();
      }));
      assert!(unwound.is_err(), "uncaught actor panic must unwind in off mode");
      assert!(system.is_terminated());
      assert!(!system.exit_on_fatal_error());
    },
    | other => panic!("unexpected subprocess mode: {other}"),
  }
}

// R6: Subprocess verification of `ChannelBoundary::exit_on_fatal_error`.
// Portable exit code assertion: 255 on Unix, -1 on Windows.
#[test]
fn r6_channel_boundary_subprocess_exit_code_matches_setting() {
  if let Ok(mode) = std::env::var(SUBPROCESS_MODE_ENV) {
    run_subprocess_mode(&mode);
    return;
  }

  let exe = std::env::current_exe().expect("current test executable");

  let on_output = Command::new(&exe)
    .args(["--exact", "r6_channel_boundary_subprocess_exit_code_matches_setting", "--nocapture"])
    .env(SUBPROCESS_MODE_ENV, "on")
    .output()
    .expect("spawn subprocess for fatal exit on");
  assert!(
    !on_output.status.success(),
    "fatal exit on mode must exit with non-zero status, stdout={}, stderr={}",
    String::from_utf8_lossy(&on_output.stdout),
    String::from_utf8_lossy(&on_output.stderr),
  );
  assert_eq!(
    on_output.status.code(),
    Some(expected_fatal_exit_code()),
    "fatal exit on mode must exit with platform exit code for -1",
  );

  let off_output = Command::new(&exe)
    .args(["--exact", "r6_channel_boundary_subprocess_exit_code_matches_setting", "--nocapture"])
    .env(SUBPROCESS_MODE_ENV, "off")
    .output()
    .expect("spawn subprocess for fatal exit off");
  assert!(
    off_output.status.success(),
    "fatal exit off mode must terminate cleanly with code 0, stdout={}, stderr={}",
    String::from_utf8_lossy(&off_output.stdout),
    String::from_utf8_lossy(&off_output.stderr),
  );
  assert_eq!(off_output.status.code(), Some(0));
}

// R7: Kernel `FatalErrorSettings` trait bounds and default no-op `ShardBoundary::exit_on_fatal_error`
// fallback for `no_std` / custom boundaries that do not override the hook.
#[test]
fn r7_default_noop_exit_hook_and_setup_traits() {
  assert_fatal_error_settings_traits::<FatalErrorSettings>();

  let mut system = ActorSystem::new("FatalNoOpBoundary", Arc::new(NoOpExitBoundary::new()));
  let actor = system.actor_of(Props::new(PanicsOnBoom::new));
  system.run_until_idle();
  actor.tell("boom", system.dead_letters());

  let unwound = panic::catch_unwind(AssertUnwindSafe(|| {
    system.run_until_idle();
  }));
  assert!(unwound.is_err(), "uncaught actor panic must unwind on default no-op boundary");
  assert!(system.is_terminated());
  assert!(system.exit_on_fatal_error());
}

// A boundary whose hook drives the system again. Before the hook moved out of
// the executor borrow, this re-entry met the borrow it still held and the
// second panic aborted the process instead of reaching the assertions.
struct ReenteringExitBoundary {
  queue: Mutex<VecDeque<Envelope>>,
  open: Mutex<bool>,
  system: Mutex<Option<WeakActorSystem>>,
  reentered: Arc<AtomicUsize>,
}

impl ReenteringExitBoundary {
  fn new(reentered: Arc<AtomicUsize>) -> Self {
    Self { queue: Mutex::new(VecDeque::new()), open: Mutex::new(true), system: Mutex::new(None), reentered }
  }

  fn attach(&self, system: WeakActorSystem) {
    *self.system.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(system);
  }
}

impl ShardBoundary for ReenteringExitBoundary {
  fn post(&self, envelope: Envelope) {
    let open = self.open.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if !*open {
      return;
    }
    self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).is_empty()
  }

  fn close(&self) {
    *self.open.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = false;
  }

  fn exit_on_fatal_error(&self) {
    let system = self.system.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take();
    if let Some(system) = system {
      system.run_until_idle();
      self.reentered.fetch_add(1, Ordering::SeqCst);
      *self.system.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(system);
    }
  }
}

// R8: The fatal-error hook runs after the executor borrow is released, so a
// boundary that re-enters the system from it does not hit `already borrowed`.
#[test]
fn r8_exit_hook_can_reenter_the_system() {
  let reentered = Arc::new(AtomicUsize::new(0));
  let boundary = Arc::new(ReenteringExitBoundary::new(Arc::clone(&reentered)));
  let handle: Arc<dyn ShardBoundary> = boundary.clone();
  let mut system = ActorSystem::new("FatalReentering", handle);
  boundary.attach(system.downgrade());

  let actor = system.actor_of(Props::new(PanicsOnBoom::new));
  system.run_until_idle();
  actor.tell("boom", system.dead_letters());

  let unwound = panic::catch_unwind(AssertUnwindSafe(|| {
    system.run_until_idle();
  }));
  assert!(unwound.is_err(), "uncaught actor panic must unwind without a catcher");
  assert_eq!(reentered.load(Ordering::SeqCst), 1, "the hook must re-enter the system and finish");
  assert!(system.is_terminated());
}
