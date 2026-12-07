// SPDX-License-Identifier: Apache-2.0
//
// Copyright (c) 2025-2026 Junichi Kato
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! RED tests for issue #2037: in a real typed `ActorSystem`, a behavior's
//! `context.log()` must emit log events to the system's event stream so
//! subscribers and `LoggingTestKit` receive them.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::{
  actor::logging::{Info, LogEvent},
  actor_ref::ActorRef as ClassicActorRef,
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed::{actor_ref::ActorRef, behavior::Behaviors};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

#[derive(Clone)]
struct LogAndReply {
  message: String,
  reply_to: ActorRef<String>,
}

#[test]
fn typed_context_log_reaches_event_stream_subscriber() {
  let mut kit = ActorTestKit::new("TypedContextLogEventStream");
  let received: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
  let captured = Arc::clone(&received);

  let weak = kit.system().classic().downgrade();
  let subscriber = weak.function_ref("log-subscriber", move |_: Option<&ClassicActorRef>, message: Message| {
    if let Some(info) = message.downcast_ref::<Info>() {
      captured.lock().unwrap().push((info.log_source().to_owned(), info.message().to_owned()));
    }
  });
  let event_stream = kit.system().classic().event_stream();
  event_stream.subscribe(Some(subscriber.clone()), EventClass::of::<Info>());

  let actor = kit.spawn_named(
    Behaviors::receive(|ctx, cmd: LogAndReply| {
      ctx.log().info(&cmd.message);
      cmd.reply_to.tell("logged".to_owned());
      Behaviors::same()
    }),
    "logger-actor",
  );

  let probe = kit.create_test_probe::<String>();
  actor.tell(LogAndReply { message: "hello from typed actor".to_owned(), reply_to: probe.actor_ref().clone() });
  assert_eq!(probe.expect_message("logged".to_owned()), "logged");

  let events = received.lock().unwrap().clone();
  event_stream.unsubscribe_all(Some(subscriber));
  kit.shutdown_test_kit();

  assert!(
    events.iter().any(|(_, text)| text == "hello from typed actor"),
    "expected Info event with message \"hello from typed actor\" on event stream, got {events:?}"
  );
}

#[test]
fn typed_context_log_is_observed_by_logging_test_kit() {
  let mut kit = ActorTestKit::new("TypedContextLogLoggingTestKit");
  let actor = kit.spawn_named(
    Behaviors::receive(|ctx, text: String| {
      ctx.log().info(&text);
      Behaviors::same()
    }),
    "stopping-actor",
  );

  LoggingTestKit::info("stopping").expect(kit.system(), || {
    actor.tell("stopping".to_owned());
  });

  kit.shutdown_test_kit();
}
