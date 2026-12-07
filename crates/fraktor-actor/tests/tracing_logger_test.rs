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

// `TracingLogger` behaviour that `Slf4jLoggerSpec` does not check (#1219).

mod support {
  mod captured_event;
  mod tracing_capture;

  pub(super) use captured_event::CapturedEvent;
  pub(super) use tracing_capture::TracingCapture;
}

use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::TracingLogger;
use fraktor_actor_kernel::kernel::actor::logging::{
  LogClass, LogLevel, LogPublisher, LoggerInitialized, Mdc, MdcValue,
};
use fraktor_actor_kernel::kernel::actor::{Props, UnhandledMessage};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use support::{CapturedEvent, TracingCapture};
use tracing_core::metadata::Level;

fn start(system_name: &str) -> (FraktorSpec, &'static TracingCapture) {
  let capture = TracingCapture::install();
  let mut spec = FraktorSpec::new(system_name);
  let logger = spec.system_mut().actor_of(Props::new(TracingLogger::new));
  spec.system().event_stream().start_default_loggers(&[logger], LogLevel::Info);
  (spec, capture)
}

#[test]
fn a_message_that_is_not_a_log_event_is_unhandled() {
  TracingCapture::install();
  let mut spec = FraktorSpec::new("TracingLoggerUnhandled");
  let seen: Arc<Mutex<Vec<UnhandledMessage>>> = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&seen);
  let listener = spec.system_mut().function_ref("unhandled", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(unhandled) = message.downcast_ref::<UnhandledMessage>() {
      sink.lock().unwrap().push(unhandled.clone());
    }
  });
  spec.system().event_stream().subscribe(Some(listener), EventClass::of::<UnhandledMessage>());
  let logger = spec.system_mut().actor_of(Props::new(TracingLogger::new));
  spec.system().event_stream().start_default_loggers(std::slice::from_ref(&logger), LogLevel::Info);

  logger.tell(String::from("not a log event"), spec.system().dead_letters());
  logger.tell(LoggerInitialized, spec.system().dead_letters());

  let is_ours = |unhandled: &UnhandledMessage| {
    unhandled.message().downcast_ref::<String>().is_some_and(|text| text == "not a log event")
  };
  spec
    .await_cond(|| seen.lock().unwrap().iter().any(is_ours) && seen.lock().unwrap().len() >= 2, Duration::from_secs(5));
  let seen = seen.lock().unwrap();
  assert_eq!(seen.len(), 2, "the stray messages are unhandled, the logger's own LoggerInitialized is not");
  assert!(seen.iter().all(|unhandled| unhandled.recipient() == &logger));
  assert!(seen.iter().any(|unhandled| unhandled.message().is::<LoggerInitialized>()));
  drop(seen);
  spec.terminate();
}

#[test]
fn a_str_value_in_the_diagnostic_context_is_its_text() {
  const SOURCE: &str = "TracingLoggerStrMdc";
  let (mut spec, capture) = start("TracingLoggerStrMdc");
  let mut mdc = Mdc::new();
  mdc.insert(String::from("user"), MdcValue::new("alice"));
  mdc.insert(String::from("count"), MdcValue::from(3_i32));
  let mut log = LogPublisher::new(&spec.system().event_stream(), SOURCE, LogClass::new(0));
  log.set_mdc(Some(&mdc));
  log.log::<&str>(LogLevel::Info, "with a str", &[]);

  let pick = |event: &CapturedEvent| event.field("pekkoSource") == Some(SOURCE);
  spec.await_cond(|| !capture.events(pick).is_empty(), Duration::from_secs(5));
  let event = capture.events(pick).remove(0);
  assert_eq!(event.level, Level::INFO);
  assert_eq!(event.target, SOURCE);
  assert_eq!(
    event.names(),
    ["message", "count", "pekkoAddress", "pekkoSource", "pekkoUid", "sourceActorSystem", "user"]
  );
  assert_eq!(event.field("user"), Some("alice"));
  assert_eq!(event.field("count"), Some("3"));
  spec.terminate();
}
