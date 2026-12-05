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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala
//
// The original holds 11 cases. The port keeps seven:
//   * "An actor system configured with multiple loggers must use several
//     loggers"
//   * "A normally configured actor system must drain logger queue on
//     system.terminate"
//   * "An actor system configured with the logging turned off must not log
//     messages to standard output"
//   * "Ticket 3671 must log message with given MDC values"
//   * "Ticket 3080 must format currentTimeMillis to a valid UTC String"
//   * "currentTimeMillisToUTCString must add trailing zeros"
//   * "currentTimeMillisToUTCString must not add trailing zeros"
// "Ticket 3671 must log message with given MDC values" builds `ActorWithMdc`
// with `Props::diagnostic`, the port's `DiagnosticActorLogging` mixin: the
// actor names its `mdc(currentMessage)`, and the library installs it on the
// actor's adapter before each message and clears it afterwards. `requestId` and
// `currentMsgLength` are the integers 1 to 4 and 22, as in the original, and an
// `MdcValue` keeps them apart from their text.
// The other four are not ported here. Three claim the standard output of
// `StdOutLogger`, whose every line carries the event's wall-clock time and
// thread, which the port's log events do not carry yet: "log messages to
// standard output" and the two `StdOutLogger` cases. Ticket 3165 claims the
// serialization of a `LogEvent`, which waits for the serialization port
// (#1185).
//
// Three differences need a note:
//   * The original names its loggers and level in configuration text. The port
//     passes the same choices to `start_default_loggers`, as
//     `event_stream_spec.rs` does.
//   * `system.log` is `LogPublisher::new` on the system's stream, which is the
//     adapter Pekko's `system.log` is.
//   * `Console.withOut` captures what the loggers print. The port's
//     `TestLogger` prints each event it receives into a `ConsoleOut`, as
//     `StdOutLogger.print` does, so "not log messages to standard output"
//     reads that the logger printed nothing.
//   * `Console.out` is a shared line buffer. `SlowLogger` writes to it as
//     `DefaultLogger` prints, and the system's `EventSink` writes to it as the
//     `StandardOutLogger` that `LoggerMailbox.cleanUp` prints to. The manual
//     executor runs nothing between the publishes and `terminate`, so all three
//     events are still queued when the logger stops, which is the backlog the
//     original's 500 ms sleep on "msg1" makes likely.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use chrono::{DateTime, TimeZone, Timelike, Utc};
use fraktor_actor_kernel::kernel::actor::logging::{
  Debug, Error, EventSink, Info, InitializeLogger, LogClass, LogEvent, LogLevel, LogPublisher, LoggerInitialized, Mdc,
  MdcValue, Warning,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, DiagnosticActorLogging, Props};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};
use fraktor_actor_kernel::kernel::helpers::current_time_millis_to_utc_string;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::supervision::SupervisorStrategy;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

const LOGGER_QUEUE: &str = "pekko.actor.mailbox.logger-queue";

#[derive(Clone)]
struct SetTarget {
  target: ActorRef,
  qualifier: i32,
}

fn as_log_event(message: &Message) -> Option<&dyn LogEvent> {
  if let Some(event) = message.downcast_ref::<Error>() {
    return Some(event);
  }
  if let Some(event) = message.downcast_ref::<Warning>() {
    return Some(event);
  }
  if let Some(event) = message.downcast_ref::<Info>() {
    return Some(event);
  }
  message.downcast_ref::<Debug>().map(|event| event as &dyn LogEvent)
}

struct TestLogger {
  qualifier: i32,
  target: Option<ActorRef>,
  out: ConsoleOut,
}

impl TestLogger {
  fn props(qualifier: i32, out: &ConsoleOut) -> Props {
    let out = out.clone();
    Props::new(move || TestLogger { qualifier, target: None, out: out.clone() })
  }
}

impl Actor for TestLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(initialize) = message.downcast_ref::<InitializeLogger>() {
      initialize
        .bus()
        .subscribe(Some(context.self_ref()), EventClass::of::<SetTarget>())
        .expect("a logger is not null");
      context.tell(&context.sender(), LoggerInitialized);
      return;
    }
    if let Some(set) = message.downcast_ref::<SetTarget>() {
      if set.qualifier == self.qualifier {
        self.target = Some(set.target.clone());
        context.tell(&set.target, String::from("OK"));
      }
      return;
    }
    let Some(event) = as_log_event(&message) else {
      return;
    };
    self.out.print(event);
    if let Some(target) = self.target.clone() {
      if event.mdc().is_empty() {
        context.tell(&target, event.message().to_string());
      } else {
        context.tell(&target, message);
      }
    }
  }
}

fn start_test_loggers(spec: &mut FraktorSpec, qualifiers: &[i32], level: LogLevel, out: &ConsoleOut) -> EventStream {
  let loggers: Vec<ActorRef> =
    qualifiers.iter().map(|qualifier| spec.system_mut().actor_of(TestLogger::props(*qualifier, out))).collect();
  let stream = spec.system().event_stream();
  stream.start_default_loggers(&loggers, level);
  stream
}

fn set_target(stream: &EventStream, probe: &mut TestProbe, qualifier: i32) {
  stream.publish(SetTarget { target: probe.ref_handle(), qualifier });
  let reply = probe.expect_msg_type::<String>();
  assert_eq!(reply, "OK");
}

fn system_log(stream: &EventStream) -> LogPublisher {
  LogPublisher::new(stream, "LoggerSpec", LogClass::new(0))
}

#[test]
fn an_actor_system_configured_with_multiple_loggers_must_use_several_loggers() {
  let mut spec = FraktorSpec::new("multipleLoggers");
  let stream = start_test_loggers(&mut spec, &[1, 2], LogLevel::Warning, &ConsoleOut::default());
  let mut probe1 = TestProbe::new(spec.system_mut());
  let mut probe2 = TestProbe::new(spec.system_mut());
  set_target(&stream, &mut probe1, 1);
  set_target(&stream, &mut probe2, 2);

  system_log(&stream).log::<&str>(LogLevel::Warning, "log it", &[]);
  assert_eq!(probe1.expect_msg_type::<String>(), "log it");
  assert_eq!(probe2.expect_msg_type::<String>(), "log it");
  spec.terminate();
}

struct ActorWithMdc {
  log: LogPublisher,
  req_id: i32,
}

impl Actor for ActorWithMdc {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.log.log::<&str>(LogLevel::Warning, text, &[]);
    }
  }
}

impl DiagnosticActorLogging for ActorWithMdc {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }

  fn mdc(&mut self, current_message: &Message) -> Mdc {
    self.req_id += 1;
    let mut mdc = Mdc::new();
    mdc.insert(String::from("requestId"), MdcValue::from(self.req_id));
    let cmim = "Current Message in MDC";
    if current_message.downcast_ref::<&'static str>() == Some(&cmim) {
      mdc.insert(String::from("currentMsg"), MdcValue::from(cmim));
      mdc.insert(String::from("currentMsgLength"), MdcValue::from(i32::try_from(cmim.len()).unwrap()));
    }
    mdc
  }
}

fn expect_warning_with_mdc(probe: &mut TestProbe, text: &str, expected: &[(&str, MdcValue)]) {
  let warning = probe.expect_msg_type::<Warning>();
  let expected: Mdc = expected.iter().map(|(key, value)| (String::from(*key), value.clone())).collect();
  assert_eq!((warning.message(), warning.mdc()), (text, &expected));
}

#[test]
fn ticket_3671_must_log_message_with_given_mdc_values() {
  let mut spec = FraktorSpec::new("ticket-3671");
  let stream = start_test_loggers(&mut spec, &[1], LogLevel::Warning, &ConsoleOut::default());
  let mut probe = TestProbe::new(spec.system_mut());
  set_target(&stream, &mut probe, 1);

  let actor = spec.system_mut().actor_of(Props::diagnostic(|log| ActorWithMdc { log, req_id: 0 }));

  let sender = spec.system().dead_letters();
  actor.tell("Processing new Request", sender.clone());
  expect_warning_with_mdc(&mut probe, "Processing new Request", &[("requestId", MdcValue::from(1_i32))]);

  actor.tell("Processing another Request", sender.clone());
  expect_warning_with_mdc(&mut probe, "Processing another Request", &[("requestId", MdcValue::from(2_i32))]);

  actor.tell("Current Message in MDC", sender.clone());
  expect_warning_with_mdc(
    &mut probe,
    "Current Message in MDC",
    &[
      ("requestId", MdcValue::from(3_i32)),
      ("currentMsg", MdcValue::from("Current Message in MDC")),
      ("currentMsgLength", MdcValue::from(22_i32)),
    ],
  );

  actor.tell("Current Message removed from MDC", sender);
  expect_warning_with_mdc(&mut probe, "Current Message removed from MDC", &[("requestId", MdcValue::from(4_i32))]);
  spec.terminate();
}

#[derive(Clone, Default)]
struct ConsoleOut(Arc<Mutex<Vec<String>>>);

impl ConsoleOut {
  fn print(&self, event: &dyn LogEvent) {
    self.0.lock().unwrap().push(event.message().to_string());
  }

  fn lines(&self) -> Vec<String> {
    self.0.lock().unwrap().clone()
  }
}

impl EventSink for ConsoleOut {
  fn publish(&self, event: &dyn LogEvent) {
    self.print(event);
  }

  fn into_any(self: Arc<Self>) -> Arc<dyn core::any::Any + Send + Sync> {
    self
  }
}

struct SlowLogger {
  out: ConsoleOut,
}

impl Actor for SlowLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.is::<InitializeLogger>() {
      context.tell(&context.sender(), LoggerInitialized);
      return;
    }
    if let Some(event) = as_log_event(&message) {
      self.out.print(event);
    }
  }
}

fn system_guardian(system: &ActorSystem) -> ActorRef {
  let root = system.dead_letters().path().parent();
  system.resolve_actor_ref(&root.with_child("system"))
}

#[test]
fn a_normally_configured_actor_system_must_drain_logger_queue_on_system_terminate() {
  let out = ConsoleOut::default();
  let mut spec = FraktorSpec::new("defaultLogger");
  spec.system().set_event_sink(Arc::new(out.clone()));
  let logger_props = Props::new({
    let out = out.clone();
    move || SlowLogger { out: out.clone() }
  })
  .with_mailbox(LOGGER_QUEUE);
  let logger = spec
    .system()
    .downgrade()
    .try_spawn_child(
      &system_guardian(spec.system()),
      logger_props,
      Some("log1"),
      SupervisorStrategy::default_strategy(),
    )
    .expect("the system guardian takes a logger");
  let stream = spec.system().event_stream();
  stream.start_default_loggers(&[logger], LogLevel::Error);

  let log = system_log(&stream);
  for text in ["msg1", "msg2", "msg3"] {
    log.log::<&str>(LogLevel::Error, text, &[]);
  }
  spec.terminate();
  assert!(spec.system().is_terminated());

  let lines = out.lines();
  assert_eq!(lines.len(), 3, "{lines:?}");
  assert!(lines.first().is_some_and(|line| line.contains("msg1")), "{lines:?}");
  assert!(lines.last().is_some_and(|line| line.contains("msg3")), "{lines:?}");
}

#[test]
fn an_actor_system_configured_with_the_logging_turned_off_must_not_log_messages_to_standard_output() {
  let out = ConsoleOut::default();
  let mut spec = FraktorSpec::new("noLogging");
  let stream = start_test_loggers(&mut spec, &[1], LogLevel::Off, &out);
  let mut probe = TestProbe::new(spec.system_mut());
  set_target(&stream, &mut probe, 1);

  system_log(&stream).log::<&str>(LogLevel::Error, "Danger! Danger!", &[]);
  probe.expect_no_message(Duration::from_millis(500));
  spec.terminate();
  assert_eq!(out.lines(), Vec::<String>::new());
}

#[test]
fn ticket_3080_must_format_current_time_millis_to_a_valid_utc_string() {
  let timestamp: DateTime<Utc> = SystemTime::now().into();
  let expected = timestamp.format("%H:%M:%S.%3fUTC").to_string();
  assert_eq!(current_time_millis_to_utc_string(timestamp.timestamp_millis()), expected);
}

#[test]
fn current_time_millis_to_utc_string_must_add_trailing_zeros() {
  let timestamp = Utc.with_ymd_and_hms(2019, 5, 5, 0, 0, 0).unwrap();
  assert_eq!(current_time_millis_to_utc_string(timestamp.timestamp_millis()), "00:00:00.000UTC");
}

#[test]
fn current_time_millis_to_utc_string_must_not_add_trailing_zeros() {
  let timestamp = Utc.with_ymd_and_hms(2019, 5, 5, 23, 59, 59).unwrap().with_nanosecond(999_000_000).unwrap();
  assert_eq!(current_time_millis_to_utc_string(timestamp.timestamp_millis()), "23:59:59.999UTC");
}
