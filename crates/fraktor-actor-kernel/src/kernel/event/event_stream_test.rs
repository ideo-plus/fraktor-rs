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
// Copyright (C) 2019-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::{format, string::String, vec::Vec};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Barrier};
use std::time::Duration;

use super::EventStream;
use crate::kernel::actor::logging::{
  Debug, Error, Info, InitializeLogger, LogEvent, LogLevel, LoggerInitialized, Warning,
};
use crate::kernel::actor::DebugSettings;
use crate::kernel::actor::UnhandledMessage;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::setup::ActorSystemSetup;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

mod event_stream_init_mbt_test;
mod event_stream_logging_mbt_test;
mod event_stream_stdout_logger_mbt_test;
mod event_stream_subscriptions_mbt_test;
mod event_stream_unsubscribe_order_mbt_test;
mod event_stream_unsubscriber_mbt_test;

fn installed_unsubscriber(stream: &EventStream) -> ActorRef {
  stream.setup.with(|setup| setup.unsubscriber.clone()).expect("the stream has an unsubscriber")
}

#[test]
fn unsubscriber_names_start_at_one_and_are_shared_across_systems() {
  const CHILD_ENV: &str = "FRAKTOR_TEST_UNSUBSCRIBER_NAMES_CHILD";
  if std::env::var_os(CHILD_ENV).is_none() {
    // Only this test can allocate unsubscriber names in the fresh process.
    let (_, module) = module_path!().split_once("::").expect("the test module has a crate prefix");
    let test_name = format!("{module}::unsubscriber_names_start_at_one_and_are_shared_across_systems");
    let output = Command::new(std::env::current_exe().expect("the test executable is available"))
      .args(["--exact", &test_name, "--format", "pretty"])
      .env(CHILD_ENV, "1")
      .output()
      .expect("the isolated test process starts");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
      output.status.success() && stdout.contains(&format!("test {test_name} ... ok")),
      "isolated test exited with {}\n{stdout}\n{stderr}",
      output.status
    );
    return;
  }

  let system_a = ActorSystem::new("UnsubscriberNamesA", Arc::new(ChannelBoundary::new()));
  let default_a = system_a.event_stream();
  let first = installed_unsubscriber(&default_a);
  default_a.start_unsubscriber();
  assert_eq!(installed_unsubscriber(&default_a), first, "restarting keeps the installed unsubscriber");

  let additional_a = EventStream::new(system_a.downgrade(), false);
  additional_a.start_unsubscriber();
  let second = installed_unsubscriber(&additional_a);

  let system_b = ActorSystem::new("UnsubscriberNamesB", Arc::new(ChannelBoundary::new()));
  let third = installed_unsubscriber(&system_b.event_stream());
  let paths = [first, second, third].map(|actor| actor.path().to_string_without_address());
  assert_eq!(
    paths,
    ["/system/eventStreamUnsubscriber-1", "/system/eventStreamUnsubscriber-2", "/system/eventStreamUnsubscriber-3"]
  );
}

#[test]
fn concurrent_init_unsubscriber_succeeds_for_exactly_one_caller() {
  const THREADS: usize = 8;
  const ROUNDS: usize = 256;

  let mut system = ActorSystem::new("ConcurrentInitInCrate", Arc::new(ChannelBoundary::new()));
  let weak = system.downgrade();
  let candidates: Vec<ActorRef> = (0..THREADS)
    .map(|index| system.function_ref(&format!("unsubscriber-{index}"), |_: Option<&ActorRef>, _: Message| {}))
    .collect();

  for round in 0..ROUNDS {
    let stream = EventStream::new(weak.clone(), false);
    let barrier = Barrier::new(THREADS);
    let outcomes: Vec<bool> = std::thread::scope(|scope| {
      let handles: Vec<_> = candidates
        .iter()
        .map(|candidate| {
          let stream = stream.clone();
          let candidate = candidate.clone();
          let barrier = &barrier;
          scope.spawn(move || {
            barrier.wait();
            stream.init_unsubscriber(candidate)
          })
        })
        .collect();
      handles.into_iter().map(|handle| handle.join().expect("caller thread panicked")).collect()
    });

    let winners: Vec<usize> = outcomes.iter().enumerate().filter_map(|(index, &won)| won.then_some(index)).collect();
    let losers = outcomes.iter().filter(|&&won| !won).count();
    let installed = installed_unsubscriber(&stream);
    assert_eq!(
      (winners.len(), losers),
      (1, THREADS - 1),
      "round {round}: expected exactly 1 winner and {} losers, got winners={winners:?} installed={}",
      THREADS - 1,
      installed.path(),
    );
    assert_eq!(
      installed, candidates[winners[0]],
      "round {round}: stored unsubscriber must match the sole winning caller",
    );
  }
}

/// The levels a default logger receives: one event of each level is
/// published and the logger reports the ones that reach it.
fn received_levels(stream: &EventStream, inbox: &mpsc::Receiver<LogLevel>) -> Vec<LogLevel> {
  while inbox.try_recv().is_ok() {}
  stream.publish(Error::new(String::from("probe"), 0, "error"));
  stream.publish(Warning::new(String::from("probe"), 0, "warning"));
  stream.publish(Info::new(String::from("probe"), 0, "info"));
  stream.publish(Debug::new(String::from("probe"), 0, "debug"));
  inbox.try_iter().collect()
}

/// A default logger that reports the level of each log event it receives.
fn level_logger(system: &mut ActorSystem) -> (ActorRef, mpsc::Receiver<LogLevel>) {
  let (sender, inbox) = mpsc::channel();
  let logger = system.function_ref("levelLogger", move |_: Option<&ActorRef>, message: Message| {
    let level = if message.is::<Error>() {
      LogLevel::Error
    } else if message.is::<Warning>() {
      LogLevel::Warning
    } else if message.is::<Info>() {
      LogLevel::Info
    } else if message.is::<Debug>() {
      LogLevel::Debug
    } else {
      return;
    };
    sender.send(level).ok();
  });
  (logger, inbox)
}

/// The levels a logger set to `level` listens to.
fn accepted(level: LogLevel) -> Vec<LogLevel> {
  [LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug].into_iter().filter(|l| *l <= level).collect()
}

#[test]
fn concurrent_set_log_level_leaves_the_loggers_on_the_saved_level() {
  const LEVELS: [LogLevel; 4] = [LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug];
  const THREADS: usize = 8;
  const ROUNDS: usize = 256;

  let mut system = ActorSystem::new("ConcurrentSetLogLevel", Arc::new(ChannelBoundary::new()));
  let (logger, inbox) = level_logger(&mut system);

  for round in 0..ROUNDS {
    let stream = EventStream::new(system.downgrade(), false);
    stream.start_default_loggers(core::slice::from_ref(&logger), LEVELS[round % 4]);
    let barrier = Barrier::new(THREADS);
    std::thread::scope(|scope| {
      for thread in 0..THREADS {
        let stream = stream.clone();
        let barrier = &barrier;
        scope.spawn(move || {
          barrier.wait();
          stream.set_log_level(LEVELS[(round + thread * 3) % 4]);
        });
      }
    });

    let saved = stream.log_level().expect("the loggers have a level");
    assert_eq!(
      received_levels(&stream, &inbox),
      accepted(saved),
      "round {round}: the loggers must listen to exactly the levels the saved level {saved:?} accepts"
    );
    stream.unsubscribe_all(Some(logger.clone()));
  }
}

#[test]
fn set_log_level_from_a_handler_inside_set_log_level_enters_again() {
  let mut system = ActorSystem::new("ReentrantSetLogLevel", Arc::new(ChannelBoundary::new()));
  let (logger, inbox) = level_logger(&mut system);
  let stream = EventStream::new(system.downgrade(), true);
  stream.start_default_loggers(core::slice::from_ref(&logger), LogLevel::Error);

  // A function reference runs on the caller's stack, so the debug event of
  // the outer call's first subscription calls `set_log_level` again from
  // inside the outer call.
  let fired = Arc::new(AtomicBool::new(false));
  let reentrant = {
    let stream = stream.clone();
    let fired = fired.clone();
    system.function_ref("reentrantSetter", move |_: Option<&ActorRef>, message: Message| {
      if message.is::<Debug>() && !fired.swap(true, Ordering::SeqCst) {
        stream.set_log_level(LogLevel::Warning);
      }
    })
  };
  stream.subscribe(Some(reentrant.clone()), EventClass::of::<Debug>());
  assert!(!fired.load(Ordering::SeqCst), "nothing reached the handler before the outer call");

  // The call runs on its own thread, so a guard that made it wait for itself
  // fails the test instead of hanging it.
  let (done, finished) = mpsc::channel();
  let caller = {
    let stream = stream.clone();
    std::thread::spawn(move || {
      stream.set_log_level(LogLevel::Info);
      done.send(()).ok();
    })
  };
  finished
    .recv_timeout(Duration::from_secs(10))
    .expect("set_log_level re-entered from its own call stack must not wait for itself");
  caller.join().expect("the calling thread ends");

  assert!(fired.load(Ordering::SeqCst), "the handler ran inside the outer call");
  assert_eq!(stream.log_level(), Some(LogLevel::Info), "the outer call saves its level last, as in Pekko");
  assert_eq!(received_levels(&stream, &inbox), accepted(LogLevel::Info));
  // The handler holds the stream, and the stream's table holds the handler.
  stream.unsubscribe_all(Some(reentrant));
}

#[test]
fn concurrent_start_unhandled_message_forwarder_starts_one_forwarder() {
  const THREADS: usize = 8;
  const ROUNDS: usize = 64;

  let mut system = ActorSystem::new("ConcurrentForwarder", Arc::new(ChannelBoundary::new()));
  let (sender, forwarded) = mpsc::channel();
  let observer = system.function_ref("forwardedDebugs", move |_: Option<&ActorRef>, message: Message| {
    if message.is::<Debug>() {
      sender.send(()).ok();
    }
  });
  let recipient = system.function_ref("unhandledRecipient", |_: Option<&ActorRef>, _: Message| {});

  for round in 0..ROUNDS {
    let stream = EventStream::new(system.downgrade(), false);
    stream.subscribe(Some(observer.clone()), EventClass::of::<Debug>());
    let barrier = Barrier::new(THREADS);
    std::thread::scope(|scope| {
      for _ in 0..THREADS {
        let stream = stream.clone();
        let barrier = &barrier;
        scope.spawn(move || {
          barrier.wait();
          stream.start_unhandled_message_forwarder();
        });
      }
    });

    while forwarded.try_recv().is_ok() {}
    stream.publish(UnhandledMessage::new("unhandled", recipient.clone(), recipient.clone()));
    assert_eq!(forwarded.try_iter().count(), 1, "round {round}: exactly one forwarder turns the message into a Debug");
  }
}

/// Builds a system whose stream has `pekko.actor.debug.event-stream` on, a
/// recorder of its `Debug` events, a subscriber on one channel the
/// unsubscriber already watches, and a `Debug` recipient that panics on the
/// record `unsubscribing <subscriber> <removal>`.
fn stream_with_failing_debug_recipient(
  removal: &'static str,
) -> (ActorSystem, EventStream, ActorRef, EventClass, mpsc::Receiver<String>) {
  let setup = ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_event_stream(true));
  let mut system = ActorSystem::with_setup("FailingDebugRecipient", Arc::new(ChannelBoundary::new()), setup);
  let stream = system.event_stream();
  let (recorded_to, recorded) = mpsc::channel();
  let recorder = system.function_ref("recorder", move |_: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      recorded_to.send(String::from(debug.message())).ok();
    }
  });
  let subscriber = system.function_ref("subscriber", |_: Option<&ActorRef>, _: Message| {});
  let trigger = format!("unsubscribing {} {removal}", subscriber.path());
  let failing = system.function_ref("failingRecipient", move |_: Option<&ActorRef>, message: Message| {
    assert!(
      !message.downcast_ref::<Debug>().is_some_and(|debug| debug.message().starts_with(&trigger)),
      "the Debug recipient fails"
    );
  });
  stream.subscribe(Some(recorder), EventClass::of::<Debug>());
  stream.subscribe(Some(failing), EventClass::of::<Debug>());
  let channel = EventClass::of::<u32>();
  stream.subscribe(Some(subscriber.clone()), channel);
  system.run_until_idle();
  (system, stream, subscriber, channel, recorded)
}

fn unwatched(recorded: &mpsc::Receiver<String>, subscriber: &ActorRef) -> bool {
  let unwatching = format!("unwatching {}, since has no subscriptions", subscriber.path());
  recorded.try_iter().any(|record| record == unwatching)
}

/// Pekko's `EventStream.unsubscribe(subscriber, channel)` sends the unregister
/// before it publishes the removal (EventStream.scala:71-79), so a `Debug`
/// recipient that fails does not keep the subscriber watched (#1399).
#[test]
fn unsubscribe_unwatches_even_when_a_debug_recipient_fails() {
  let (mut system, stream, subscriber, channel, recorded) = stream_with_failing_debug_recipient("from channel");

  let call =
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| stream.unsubscribe(Some(subscriber.clone()), channel)));
  system.run_until_idle();

  assert!(call.is_err(), "the failure of the Debug recipient reaches the caller");
  assert!(unwatched(&recorded, &subscriber), "the unsubscriber still watches a subscriber with no subscription");
}

/// Pekko's `EventStream.unsubscribe(subscriber)` sends the unregister before it
/// publishes the removal (EventStream.scala:84-90) (#1399).
#[test]
fn unsubscribe_all_unwatches_even_when_a_debug_recipient_fails() {
  let (mut system, stream, subscriber, _, recorded) = stream_with_failing_debug_recipient("from all channels");

  let call =
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| stream.unsubscribe_all(Some(subscriber.clone()))));
  system.run_until_idle();

  assert!(call.is_err(), "the failure of the Debug recipient reaches the caller");
  assert!(unwatched(&recorded, &subscriber), "the unsubscriber still watches a subscriber with no subscription");
}

/// Pekko's `StandardOutLogger` is a `MinimalActorRef`, whose
/// `sendSystemMessage` does nothing (`ActorRef.scala:475, 489`), so the
/// unsubscriber's `Watch` never ends it and the channels set up while the
/// default loggers stop keep reaching it (`event/Logging.scala:183-205`).
#[test]
fn the_unsubscriber_keeps_the_standard_out_logger_set_up_while_the_loggers_stop() {
  use crate::kernel::actor::logging::StandardOutLogger;

  let mut system = ActorSystem::new("StdoutLoggerWatched", Arc::new(ChannelBoundary::new()));
  let stream = system.event_stream();
  drop(stream.stop_default_loggers());
  system.run_until_idle();

  assert!(
    stream.bus.recipients(LogLevel::Warning.event_class()).contains(&StandardOutLogger::actor_ref()),
    "the unsubscriber took the standard out logger off as if it had stopped"
  );
}

struct SenderRecorder {
  senders: mpsc::Sender<ActorRef>,
}

impl Actor for SenderRecorder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<u32>().is_some() {
      self.senders.send(context.sender()).ok();
    }
  }
}

/// Pekko's `EventStream.publish(event, subscriber)` sends `subscriber ! event`
/// from the stream, which is no actor, so the sender is `Actor.noSender`
/// (EventStream.scala:51-54) and the subscriber reads the system's dead
/// letters as its `sender()` (AbstractDispatcher.scala:43-51) (#1810).
#[test]
fn publish_reaches_an_actor_subscriber_from_the_system_dead_letters() {
  let mut system = ActorSystem::new("PublishSenderActor", Arc::new(ChannelBoundary::new()));
  let (senders_to, senders) = mpsc::channel();
  let subscriber = system.actor_of(Props::new(move || SenderRecorder { senders: senders_to.clone() }));
  let stream = system.event_stream();
  stream.subscribe(Some(subscriber.clone()), EventClass::of::<u32>());
  system.run_until_idle();

  stream.publish(7_u32);
  system.run_until_idle();

  let sender = senders.try_recv().expect("the subscriber receives the event");
  assert_ne!(sender, subscriber, "the subscriber is not its own sender");
  assert_eq!(sender, system.dead_letters());
}

/// A function reference receives Pekko's `null` sender as `None`
/// (EventStream.scala:51-54, FunctionRef.!) (#1810).
#[test]
fn publish_reaches_a_function_reference_subscriber_with_no_sender() {
  let mut system = ActorSystem::new("PublishSenderFunction", Arc::new(ChannelBoundary::new()));
  let (senders_to, senders) = mpsc::channel();
  let subscriber = system.function_ref("subscriber", move |sender: Option<&ActorRef>, message: Message| {
    if message.downcast_ref::<u32>().is_some() {
      senders_to.send(sender.cloned()).ok();
    }
  });
  let stream = system.event_stream();
  stream.subscribe(Some(subscriber), EventClass::of::<u32>());

  stream.publish(7_u32);
  system.run_until_idle();

  assert_eq!(senders.try_recv().expect("the subscriber receives the event"), None);
}

/// The unsubscriber's `watching` record goes through the same
/// `EventStream.publish` (EventStreamUnsubscriber.scala:40-47), so its
/// recipients get no sender either, as do the stream's own `subscribing`
/// records (EventStream.scala:62-63) (#1810).
#[test]
fn debug_records_of_the_stream_and_its_unsubscriber_reach_their_recipients_with_no_sender() {
  let setup = ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_event_stream(true));
  let mut system = ActorSystem::with_setup("DebugRecordSender", Arc::new(ChannelBoundary::new()), setup);
  let stream = system.event_stream();
  let (records_to, records) = mpsc::channel();
  let recorder = system.function_ref("recorder", move |sender: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      records_to.send((String::from(debug.message()), sender.cloned())).ok();
    }
  });
  stream.subscribe(Some(recorder), EventClass::of::<Debug>());
  system.run_until_idle();
  records.try_iter().for_each(drop);
  let subscriber = system.function_ref("subscriber", |_: Option<&ActorRef>, _: Message| {});

  stream.subscribe(Some(subscriber.clone()), EventClass::of::<u32>());
  system.run_until_idle();

  let records: Vec<(String, Option<ActorRef>)> = records.try_iter().collect();
  let subscribing = format!("subscribing {} to channel", subscriber.path());
  let watching = format!("watching {}", subscriber.path());
  assert!(records.iter().any(|(text, _)| text.starts_with(&subscribing)), "no subscribing record in {records:?}");
  assert!(records.iter().any(|(text, _)| text.starts_with(&watching)), "no watching record in {records:?}");
  for (text, sender) in &records {
    assert_eq!(sender, &None, "the record {text:?} carries a sender");
  }
}

enum LoggerStart {
  Asked { sender: ActorRef, logger: ActorRef },
  AnswerCameBack,
}

/// A logger that answers `InitializeLogger` the way Pekko's loggers do
/// (`EventStreamSpec.scala:53-56`, `LoggerSpec.scala:105-107`) and records
/// who asked and whether its answer came back to it.
struct AnsweringLogger {
  starts: mpsc::Sender<LoggerStart>,
}

impl Actor for AnsweringLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.is::<InitializeLogger>() {
      let sender = context.sender();
      self.starts.send(LoggerStart::Asked { sender: sender.clone(), logger: context.self_ref() }).ok();
      context.tell(&sender, LoggerInitialized);
    } else if message.is::<LoggerInitialized>() {
      self.starts.send(LoggerStart::AnswerCameBack).ok();
    }
  }
}

/// Pekko's `LoggingBus.addLogger` asks the logger with
/// `actor ? InitializeLogger(this)` (Logging.scala:216-243), so the logger's
/// `sender()` is the temporary reply address of the ask, below `/temp`, and
/// the `LoggerInitialized` it sends there does not come back to it (#1844).
#[test]
fn start_default_loggers_asks_each_logger_from_a_temporary_reply_address() {
  let mut system = ActorSystem::new("LoggerStartSender", Arc::new(ChannelBoundary::new()));
  let (starts_to, starts) = mpsc::channel();
  let logger = system.actor_of(Props::new(move || AnsweringLogger { starts: starts_to.clone() }));
  let stream = system.event_stream();

  stream.start_default_loggers(core::slice::from_ref(&logger), LogLevel::Info);
  system.run_until_idle();

  let starts: Vec<LoggerStart> = starts.try_iter().collect();
  let seen: Vec<String> = starts
    .iter()
    .map(|start| match start {
      | LoggerStart::Asked { sender, .. } => format!("asked from {}", sender.path()),
      | LoggerStart::AnswerCameBack => String::from("answer came back"),
    })
    .collect();
  assert_eq!(starts.len(), 1, "the logger is asked once and its answer does not come back to it: {seen:?}");
  let LoggerStart::Asked { sender, logger: asked } = &starts[0] else {
    panic!("the answer came back to the logger");
  };
  assert_eq!(asked, &logger);
  assert_ne!(sender, &logger, "the logger is not its own asker");
  let elements = sender.path().elements();
  assert_eq!(elements.first().map(String::as_str), Some("temp"), "the asker {} is below /temp", sender.path());
}
