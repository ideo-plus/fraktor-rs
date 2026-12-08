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

//! Tests automatic startup of configured loggers during `ActorSystem` boot
//! (`pekko.loggers` / `pekko.loggers-dispatcher`, #2024) in `no_std` builds.

use alloc::{
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::{
  sync::atomic::{AtomicBool, Ordering},
  time::Duration,
};

use crate::kernel::{
  actor::{
    actor_system::ActorSystem,
    dispatch_settings::{DispatchSettings, MailboxDefinition},
    logging::{
      Info, InitializeLogger, LogEvent, LogLevel, LoggerInitializationException, LoggerInitialized, LoggerSpec,
      LoggersSetup, StandardOutLogger,
    },
    setup::ActorSystemSetup,
    Actor, ActorContext, LoggingSettings, Props,
  },
  message::Message,
  sync::Arc,
  tests::ChannelBoundary,
};

struct RecordingLogger {
  answer: Option<&'static str>,
  started: Arc<spin::Mutex<Vec<String>>>,
  received: Arc<spin::Mutex<Vec<String>>>,
  stopped: Arc<AtomicBool>,
}

impl Actor for RecordingLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.is::<InitializeLogger>() {
      self.started.lock().push(context.self_ref().path().name().to_string());
      match self.answer {
        | Some("LoggerInitialized") => context.tell(&context.sender(), LoggerInitialized),
        | Some(other) => context.tell(&context.sender(), String::from(other)),
        | None => {},
      }
      return;
    }
    if let Some(info) = message.downcast_ref::<Info>() {
      self.received.lock().push(info.message().to_string());
    }
  }

  fn post_stop(&mut self) {
    self.stopped.store(true, Ordering::SeqCst);
  }
}

fn recording_logger_props(
  answer: Option<&'static str>,
  started: &Arc<spin::Mutex<Vec<String>>>,
  received: &Arc<spin::Mutex<Vec<String>>>,
  stopped: &Arc<AtomicBool>,
) -> Props {
  let started = Arc::clone(started);
  let received = Arc::clone(received);
  let stopped = Arc::clone(stopped);
  Props::new(move || RecordingLogger {
    answer,
    started: Arc::clone(&started),
    received: Arc::clone(&received),
    stopped: Arc::clone(&stopped),
  })
}

#[test]
fn actor_system_new_starts_default_logger_under_system_log1() {
  let system = ActorSystem::new("DefaultLoggerBoot", Arc::new(ChannelBoundary::new()));
  let resolved = system.resolve_actor_ref(&system.system_guardian().path().with_child("log1-DefaultLogger"));
  assert_eq!(resolved.path().name(), "log1-DefaultLogger");
  assert!(!resolved.is_terminated(), "DefaultLogger must be alive under /system/log1-DefaultLogger");
  assert_eq!(system.event_stream().log_level(), Some(LogLevel::Info));
}

#[test]
fn empty_loggers_setup_falls_back_to_default_logger() {
  let setup = ActorSystemSetup::empty().and(LoggersSetup::defaults().with_loggers(Vec::new()));
  let system = ActorSystem::with_setup("EmptyLoggersFallback", Arc::new(ChannelBoundary::new()), setup);
  let resolved = system.resolve_actor_ref(&system.system_guardian().path().with_child("log1-DefaultLogger"));
  assert_eq!(resolved.path().name(), "log1-DefaultLogger");
  assert!(!resolved.is_terminated(), "empty pekko.loggers must fall back to DefaultLogger");
}

#[test]
fn standard_out_logger_entry_keeps_stdout_subscribed_without_spawning_actor() {
  let setup =
    ActorSystemSetup::empty().and(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let system = ActorSystem::with_setup("StdoutOnlyLogger", Arc::new(ChannelBoundary::new()), setup);
  let resolved = system.resolve_actor_ref(&system.system_guardian().path().with_child("log1-DefaultLogger"));
  assert!(resolved.is_terminated(), "StandardOutLogger entry must not spawn /system/log1-DefaultLogger");
  assert!(
    system.event_stream().unsubscribe(Some(StandardOutLogger::actor_ref()), LogLevel::Warning.event_class()),
    "StandardOutLogger must remain subscribed when explicitly configured",
  );
}

#[test]
fn custom_loggers_start_in_order_with_configured_dispatcher() {
  let started = Arc::new(spin::Mutex::new(Vec::new()));
  let received = Arc::new(spin::Mutex::new(Vec::new()));
  let stopped = Arc::new(AtomicBool::new(false));
  let mut dispatch = DispatchSettings::new();
  dispatch.define_dispatcher("custom-loggers-dispatcher", MailboxDefinition::new(None, None));
  let setup = ActorSystemSetup::empty()
    .and(dispatch)
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Info))
    .and(LoggersSetup::defaults().with_loggers_dispatcher("custom-loggers-dispatcher").with_loggers(vec![
      LoggerSpec::new("First", recording_logger_props(Some("LoggerInitialized"), &started, &received, &stopped)),
      LoggerSpec::for_actor::<RecordingLogger>(recording_logger_props(
        Some("LoggerInitialized"),
        &started,
        &received,
        &stopped,
      )),
    ]));
  let mut system = ActorSystem::with_setup("CustomLoggersBoot", Arc::new(ChannelBoundary::new()), setup);
  assert_eq!(*started.lock(), vec![String::from("log1-First"), String::from("log2-RecordingLogger")]);

  system.event_stream().publish(Info::new(String::from("test"), 0, "hello configured loggers"));
  system.run_until_idle();
  assert_eq!(
    *received.lock(),
    vec![String::from("hello configured loggers"), String::from("hello configured loggers")]
  );
}

#[test]
fn try_with_setup_returns_error_and_terminates_system_when_logger_fails_to_initialize() {
  let started = Arc::new(spin::Mutex::new(Vec::new()));
  let received = Arc::new(spin::Mutex::new(Vec::new()));
  let first_stopped = Arc::new(AtomicBool::new(false));
  let second_stopped = Arc::new(AtomicBool::new(false));
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_logger_startup_timeout(Duration::from_millis(20)))
    .and(LoggersSetup::defaults().with_loggers(vec![
      LoggerSpec::new(
        "GoodLogger",
        recording_logger_props(Some("LoggerInitialized"), &started, &received, &first_stopped),
      ),
      LoggerSpec::new("BadLogger", recording_logger_props(Some("wrong"), &started, &received, &second_stopped)),
    ]));

  let failure = ActorSystem::try_with_setup("FailingLoggerBoot", Arc::new(ChannelBoundary::new()), setup)
    .expect_err("system startup must fail when a configured logger rejects InitializeLogger");

  let cause = failure.with_cause_ref::<LoggerInitializationException, _>(|cause| String::from(cause.message()));
  assert_eq!(
    cause,
    Ok(Some(String::from("Logger log2-BadLogger did not respond with LoggerInitialized, sent instead wrong")))
  );
  assert!(first_stopped.load(Ordering::SeqCst), "half-started system must terminate and stop earlier loggers");
}

#[test]
fn try_with_setup_returns_error_and_terminates_system_when_logger_times_out() {
  let started = Arc::new(spin::Mutex::new(Vec::new()));
  let received = Arc::new(spin::Mutex::new(Vec::new()));
  let first_stopped = Arc::new(AtomicBool::new(false));
  let silent_stopped = Arc::new(AtomicBool::new(false));
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_logger_startup_timeout(Duration::from_millis(20)))
    .and(LoggersSetup::defaults().with_loggers(vec![
      LoggerSpec::new(
        "GoodLogger",
        recording_logger_props(Some("LoggerInitialized"), &started, &received, &first_stopped),
      ),
      LoggerSpec::new("SilentLogger", recording_logger_props(None, &started, &received, &silent_stopped)),
    ]));

  let failure = ActorSystem::try_with_setup("TimeoutLoggerBoot", Arc::new(ChannelBoundary::new()), setup)
    .expect_err("system startup must fail when a configured logger times out");

  let cause = failure.with_cause_ref::<LoggerInitializationException, _>(|cause| String::from(cause.message()));
  assert_eq!(
    cause,
    Ok(Some(String::from("Logger log2-SilentLogger did not respond with LoggerInitialized, sent instead [TIMEOUT]")))
  );
  assert!(first_stopped.load(Ordering::SeqCst), "half-started system must terminate on timeout");
}

#[test]
fn try_with_setup_returns_error_when_loggers_dispatcher_is_missing() {
  let setup =
    ActorSystemSetup::empty().and(LoggersSetup::defaults().with_loggers_dispatcher("missing-logger-dispatcher"));

  let failure = ActorSystem::try_with_setup("MissingDispatcherBoot", Arc::new(ChannelBoundary::new()), setup)
    .expect_err("system startup must fail when pekko.loggers-dispatcher does not exist");

  assert!(failure.to_string().contains("Could not start logger due to"), "unexpected failure message: {failure}",);
}
