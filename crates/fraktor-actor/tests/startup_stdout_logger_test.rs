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

// #1187 (docs/pekko-differences.md row 185): Pekko v2.0.0 `ActorSystem.scala:985`
// calls `eventStream.startStdoutLogger(settings)` before `createScheduler()`
// (`ActorSystem.scala:996`), so a tick-duration adjustment warning emitted during
// `LightArrayRevolverScheduler` startup (`LightArrayRevolverScheduler.scala:62-87`)
// is printed to stdout by `StandardOutLogger` (`event/Logging.scala:85-205, 1005-1148`).
// `startDefaultLoggers` takes the logger off once the system has started, and
// `stopDefaultLoggers` sets it up again while the system shuts down.

use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{
  InitializeLogger, LogEvent, LoggerInitialized, LoggerSpec, LoggersSetup, Warning,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, LoggingSettings, Props, SchedulerSettings};
use fraktor_actor_kernel::kernel::message::Message;

const CHILD_ENV: &str = "FRAKTOR_TEST_RUN_STARTUP_STDOUT_CHILD";

fn expected_warning_fragment() -> &'static str {
  if cfg!(windows) {
    "requirement failed: minimum supported pekko.scheduler.tick-duration on Windows is 10ms, adjusted to 10ms now."
  } else {
    "requirement failed: minimum supported pekko.scheduler.tick-duration is 1ms, adjusted to 1ms now."
  }
}

#[test]
fn startup_tick_warning_reaches_stdout_via_standard_out_logger() {
  if std::env::var_os(CHILD_ENV).is_some() {
    let settings =
      SchedulerSettings::new(Duration::from_nanos(1)).with_error_on_tick_duration_verification_failed(false);
    let setup = ActorSystemSetup::empty().with_setup(settings);
    let mut system = ActorSystem::with_setup("TickWarnStdout", Arc::new(ChannelBoundary::new()), setup);
    let terminated = system.terminate();
    drop(terminated);
    return;
  }

  let output = Command::new(std::env::current_exe().expect("test executable"))
    .arg("--exact")
    .arg("startup_tick_warning_reaches_stdout_via_standard_out_logger")
    .arg("--nocapture")
    .env(CHILD_ENV, "1")
    .output()
    .expect("spawn child test process");

  assert!(
    output.status.success(),
    "child process failed: status={:?}, stderr={}",
    output.status,
    String::from_utf8_lossy(&output.stderr),
  );

  let stdout = String::from_utf8_lossy(&output.stdout);
  let expected = expected_warning_fragment();
  assert!(
    stdout.contains(expected),
    "expected startup tick warning on stdout via StandardOutLogger (ActorSystem.scala:985,996), got stdout: {stdout:?}",
  );
}

/// Runs `case` in a child process of this test binary and returns what it
/// printed to its standard output.
fn stdout_of(test: &str, case: &str) -> String {
  let output = Command::new(std::env::current_exe().expect("test executable"))
    .arg("--exact")
    .arg(test)
    .arg("--nocapture")
    .env(CHILD_ENV, case)
    .output()
    .expect("spawn child test process");
  assert!(output.status.success(), "child process failed: {}", String::from_utf8_lossy(&output.stderr));
  String::from_utf8_lossy(&output.stdout).into_owned()
}

const AFTER_START: &str = "a warning published after the system has started";
const AFTER_TERMINATION: &str = "a warning published while the system shuts down";

// `startDefaultLoggers` unsubscribes `StandardOutLogger` once the system has
// started (`event/Logging.scala:173-175`): a warning published then is not
// printed by it.
#[test]
fn the_standard_out_logger_leaves_once_the_system_has_started() {
  if std::env::var_os(CHILD_ENV).is_some() {
    let mut system = ActorSystem::new("StdoutAfterStart", Arc::new(ChannelBoundary::new()));
    system.event_stream().publish(Warning::new("test".to_string(), 0, AFTER_START));
    drop(system.terminate());
    return;
  }
  let stdout = stdout_of("the_standard_out_logger_leaves_once_the_system_has_started", "1");
  assert!(!stdout.contains(AFTER_START), "got stdout: {stdout:?}");
}

// `stopDefaultLoggers` sets `StandardOutLogger` up again while the system shuts
// down (`event/Logging.scala:183-205`): a warning published then is printed.
#[test]
fn the_standard_out_logger_returns_while_the_system_shuts_down() {
  if std::env::var_os(CHILD_ENV).is_some() {
    let mut system = ActorSystem::new("StdoutAfterTermination", Arc::new(ChannelBoundary::new()));
    let stream = system.event_stream();
    drop(system.terminate_and_run());
    stream.publish(Warning::new("test".to_string(), 0, AFTER_TERMINATION));
    return;
  }
  let stdout = stdout_of("the_standard_out_logger_returns_while_the_system_shuts_down", "1");
  assert!(stdout.contains(AFTER_TERMINATION), "got stdout: {stdout:?}");
}

// #2026: start_default_loggers must publish Debug("logger <name> started")
// (Logging.scala:240) and Debug("Default Loggers started") (Logging.scala:177)
// with logSource "EventStream(<system>)".
#[test]
fn start_default_loggers_must_publish_logger_started_and_default_loggers_started_debug() {
  struct DebugRecorder {
    seen: Arc<std::sync::Mutex<Vec<(String, String)>>>,
  }

  impl fraktor_actor_kernel::kernel::actor::Actor for DebugRecorder {
    fn receive(
      &mut self,
      _context: &mut fraktor_actor_kernel::kernel::actor::ActorContext<'_>,
      message: fraktor_actor_kernel::kernel::message::Message,
    ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
      if let Some(debug) = message.downcast_ref::<fraktor_actor_kernel::kernel::actor::logging::Debug>() {
        self.seen.lock().unwrap().push((debug.log_source().to_string(), debug.message().to_string()));
      };
      Ok(())
    }
  }

  struct InitLogger;
  impl fraktor_actor_kernel::kernel::actor::Actor for InitLogger {
    fn receive(
      &mut self,
      context: &mut fraktor_actor_kernel::kernel::actor::ActorContext<'_>,
      message: fraktor_actor_kernel::kernel::message::Message,
    ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
      if message.is::<fraktor_actor_kernel::kernel::actor::logging::InitializeLogger>() {
        context.sender().tell(fraktor_actor_kernel::kernel::actor::logging::LoggerInitialized, context.self_ref());
      };
      Ok(())
    }
  }

  let mut system = ActorSystem::new("LoggerStartDebug", Arc::new(ChannelBoundary::new()));
  let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
  let slot = Arc::clone(&seen);
  let recorder = system
    .actor_of_named(
      fraktor_actor_kernel::kernel::actor::Props::new(move || DebugRecorder { seen: Arc::clone(&slot) }),
      "debug-recorder",
    )
    .unwrap();
  system.event_stream().subscribe(
    Some(recorder),
    fraktor_actor_kernel::kernel::event::EventClass::of::<fraktor_actor_kernel::kernel::actor::logging::Debug>(),
  );

  let logger = system
    .actor_of_named(fraktor_actor_kernel::kernel::actor::Props::new(|| InitLogger), "log1-DefaultLogger")
    .unwrap();
  system
    .event_stream()
    .start_default_loggers(&[logger], fraktor_actor_kernel::kernel::actor::logging::LogLevel::Debug)
    .expect("the logger starts");
  system.run_until_idle();

  let expected_source = format!("EventStream({})", system.dead_letters().path().root().address());
  let records = seen.lock().unwrap().clone();
  assert_eq!(
    records,
    vec![
      (expected_source.clone(), String::from("logger log1-DefaultLogger started")),
      (expected_source, String::from("Default Loggers started")),
    ],
    "expected start_default_loggers to publish logger started and Default Loggers started Debug events",
  );
}

// #2026: start_default_loggers writes "error while starting up loggers" and
// the failure details to stderr when a logger fails to start (Logging.scala:183-184).
#[test]
fn start_default_loggers_must_write_error_to_stderr_when_a_logger_fails_to_start() {
  struct WrongLogger;
  impl fraktor_actor_kernel::kernel::actor::Actor for WrongLogger {
    fn receive(
      &mut self,
      context: &mut fraktor_actor_kernel::kernel::actor::ActorContext<'_>,
      message: fraktor_actor_kernel::kernel::message::Message,
    ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
      if message.is::<fraktor_actor_kernel::kernel::actor::logging::InitializeLogger>() {
        context.sender().tell("not-initialized", context.self_ref());
      };
      Ok(())
    }
  }

  if std::env::var_os(CHILD_ENV).is_some() {
    let mut system = ActorSystem::new("LoggerStartStderr", Arc::new(ChannelBoundary::new()));
    let logger = system
      .actor_of_named(fraktor_actor_kernel::kernel::actor::Props::new(|| WrongLogger), "log1-WrongLogger")
      .unwrap();
    let result = system
      .event_stream()
      .start_default_loggers(&[logger], fraktor_actor_kernel::kernel::actor::logging::LogLevel::Info);
    assert!(result.is_err(), "expected start_default_loggers to fail");
    drop(system.terminate());
    return;
  }

  let output = Command::new(std::env::current_exe().expect("test executable"))
    .arg("--exact")
    .arg("start_default_loggers_must_write_error_to_stderr_when_a_logger_fails_to_start")
    .arg("--nocapture")
    .env(CHILD_ENV, "1")
    .output()
    .expect("spawn child test process");

  assert!(
    output.status.success(),
    "child process failed: status={:?}, stderr={}",
    output.status,
    String::from_utf8_lossy(&output.stderr),
  );
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(
    stderr.contains("error while starting up loggers\n"),
    "expected stderr header from start_default_loggers, got stderr: {stderr:?}",
  );
  let expected_detail = "org.apache.pekko.event.Logging$LoggerInitializationException: Logger log1-WrongLogger did \
                         not respond with LoggerInitialized, sent instead not-initialized";
  assert!(
    stderr.contains(expected_detail),
    "expected stderr failure detail from start_default_loggers, got stderr: {stderr:?}",
  );
}

// #2024: ActorSystem startup must start the configured loggers (defaulting to
// DefaultLogger under /system/log1-* per reference.conf:19, ActorRefProvider.scala:626,
// Logging.scala:124-187) without requiring callers to invoke start_default_loggers manually.
#[test]
fn actor_system_startup_must_start_default_logger_automatically() {
  let mut system = ActorSystem::new("DefaultLoggerStartup", Arc::new(ChannelBoundary::new()));
  system.run_until_idle();

  let selection = system.actor_selection_from_string("/system/log1-*");
  let ask = selection.ask(fraktor_actor_kernel::kernel::actor::Identify::new(1_u32));
  system.run_until_idle();

  let response = ask.try_await_result(Duration::from_secs(1));
  let started_logger = response.ok().and_then(|msg| {
    msg.downcast_ref::<fraktor_actor_kernel::kernel::actor::ActorIdentity>().and_then(|id| id.actor_ref().cloned())
  });
  assert!(
    started_logger.is_some(),
    "ActorSystem startup did not start any default logger actor under /system/log1-* (#2024)"
  );
  assert_eq!(started_logger.unwrap().path().name(), "log1-DefaultLogger");
}

#[test]
fn actor_system_startup_failure_terminates_half_started_system() {
  struct StopTracker {
    reply: bool,
    stopped: Arc<std::sync::atomic::AtomicBool>,
  }

  impl Actor for StopTracker {
    fn receive(
      &mut self,
      context: &mut ActorContext<'_>,
      message: Message,
    ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
      if message.is::<InitializeLogger>() && self.reply {
        context.tell(&context.sender(), LoggerInitialized);
      };
      Ok(())
    }

    fn post_stop(&mut self) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
      self.stopped.store(true, std::sync::atomic::Ordering::SeqCst);
      Ok(())
    }
  }

  let first_stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
  let second_stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
  let make_setup = |first: &Arc<std::sync::atomic::AtomicBool>, second: &Arc<std::sync::atomic::AtomicBool>| {
    let first = Arc::clone(first);
    let second = Arc::clone(second);
    ActorSystemSetup::empty()
      .and(LoggingSettings::defaults().with_logger_startup_timeout(Duration::from_millis(20)))
      .and(LoggersSetup::defaults().with_loggers(vec![
        LoggerSpec::new("First", Props::new(move || StopTracker { reply: true, stopped: Arc::clone(&first) })),
        LoggerSpec::new("Silent", Props::new(move || StopTracker { reply: false, stopped: Arc::clone(&second) })),
      ]))
  };

  let err = ActorSystem::try_with_setup(
    "FailingTrySetup",
    Arc::new(ChannelBoundary::new()),
    make_setup(&first_stopped, &second_stopped),
  )
  .expect_err("try_with_setup must fail on silent logger");
  assert!(err.to_string().contains("Could not start logger"), "{err}");
  assert!(
    first_stopped.load(std::sync::atomic::Ordering::SeqCst),
    "try_with_setup must terminate the half-started system on failure",
  );

  let first_stopped_panic = Arc::new(std::sync::atomic::AtomicBool::new(false));
  let second_stopped_panic = Arc::new(std::sync::atomic::AtomicBool::new(false));
  let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
    let _system = ActorSystem::with_setup(
      "FailingWithSetup",
      Arc::new(ChannelBoundary::new()),
      make_setup(&first_stopped_panic, &second_stopped_panic),
    );
  }));
  assert!(panicked.is_err(), "with_setup must panic when a configured logger fails to start");
  assert!(
    first_stopped_panic.load(std::sync::atomic::Ordering::SeqCst),
    "with_setup must terminate the half-started system before panicking",
  );
}
