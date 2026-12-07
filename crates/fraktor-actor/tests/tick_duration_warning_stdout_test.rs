// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Where the warning of an adjusted scheduler tick goes.
//!
//! Pekko v2.0.0 subscribes the `StandardOutLogger` before it creates the
//! scheduler (`ActorSystem.scala:985-996`), and the scheduler logs the
//! adjusted tick through the system's log
//! (`LightArrayRevolverScheduler.scala:62-87`), so the warning is printed to
//! the standard output, as `StandardOutLogger.print` formats a `Warning`
//! (`event/Logging.scala:1005-1148`), and no subscriber of the event stream
//! can receive it.

use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::logging::{LogEvent, Warning};
use fraktor_actor_kernel::kernel::actor::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::setup::ActorSystemSetup;

const CHILD_ENV: &str = "FRAKTOR_TICK_DURATION_WARNING_STDOUT_CHILD";

/// Runs `case` in a child process of this binary and returns the child's
/// standard output; in the child itself it runs `body` and returns `None`.
fn standard_out_of(case: &str, body: impl FnOnce()) -> Option<String> {
  if std::env::var_os(CHILD_ENV).is_some() {
    body();
    return None;
  }
  let child = Command::new(std::env::current_exe().expect("the path of this test binary"))
    .args(["--exact", case, "--test-threads=1", "--nocapture"])
    .env(CHILD_ENV, "1")
    .output()
    .expect("the test binary runs again");
  let stdout = String::from_utf8_lossy(&child.stdout).into_owned();
  let stderr = String::from_utf8_lossy(&child.stderr);
  assert!(child.status.success(), "the child run failed ({}):\n{stdout}\n{stderr}", child.status);
  assert!(stdout.contains("1 passed"), "the child run did not run the case:\n{stdout}\n{stderr}");
  Some(stdout)
}

fn adjusting_system(name: &str) -> ActorSystem {
  let settings = SchedulerSettings::new(Duration::from_nanos(1)).with_error_on_tick_duration_verification_failed(false);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty().with_setup(settings))
}

fn expected_warning() -> &'static str {
  if cfg!(windows) {
    "requirement failed: minimum supported pekko.scheduler.tick-duration on Windows is 10ms, adjusted to 10ms now."
  } else {
    "requirement failed: minimum supported pekko.scheduler.tick-duration is 1ms, adjusted to 1ms now."
  }
}

#[test]
fn an_adjusted_tick_is_printed_to_the_standard_output_while_the_system_is_created() {
  let Some(stdout) =
    standard_out_of("an_adjusted_tick_is_printed_to_the_standard_output_while_the_system_is_created", || {
      let system = adjusting_system("TickWarningStdout");
      drop(system);
    })
  else {
    return;
  };
  // `[WARN] [<timestamp>] [<thread>] [<source>] <message>`; the test harness
  // prints the test's name on the line the warning starts.
  let expected = format!("] [org.apache.pekko.actor.ActorSystemImpl(TickWarningStdout)] {}", expected_warning());
  let printed = stdout.lines().filter(|line| line.contains("tick-duration")).collect::<Vec<_>>();
  assert_eq!(printed.len(), 1, "{stdout}");
  assert!(printed[0].contains("[WARN] ["), "{stdout}");
  assert!(printed[0].ends_with(expected.as_str()), "{stdout}");
}

#[test]
fn an_adjusted_tick_does_not_reach_the_event_stream() {
  let mut system = adjusting_system("TickWarningStream");
  let warnings = Arc::new(Mutex::new(Vec::new()));
  let seen = Arc::clone(&warnings);
  let listener = system.function_ref("warnings", move |_: &ActorRef, message: Message| {
    if let Some(warning) = message.downcast_ref::<Warning>() {
      seen.lock().unwrap().push(warning.message().to_string());
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Warning>());
  system.run_until_idle();

  assert!(warnings.lock().unwrap().iter().all(|message| !message.contains("tick-duration")), "{warnings:?}");
}
