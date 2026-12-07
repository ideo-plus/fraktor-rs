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
use fraktor_actor_kernel::kernel::actor::logging::Warning;
use fraktor_actor_kernel::kernel::actor::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::setup::ActorSystemSetup;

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
