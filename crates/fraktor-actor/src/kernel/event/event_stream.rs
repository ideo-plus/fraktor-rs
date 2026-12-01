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

//! The stream that delivers events to their subscribers.

use alloc::format;
use alloc::string::String;
use alloc::string::ToString;
use alloc::vec::Vec;
use core::any::Any;
use core::sync::atomic::AtomicUsize;
use core::sync::atomic::Ordering;

use crate::kernel::actor::Logging::Debug;
use crate::kernel::actor::Logging::Error;
use crate::kernel::actor::Logging::Info;
use crate::kernel::actor::Logging::InitializeLogger;
use crate::kernel::actor::Logging::LogEvent;
use crate::kernel::actor::Logging::LogLevel;
use crate::kernel::actor::Logging::Warning;
use crate::kernel::actor::Terminated;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::WeakActorSystem;
use crate::kernel::event::event_stream_bus::EventStreamBusWeak;
use crate::kernel::event::EventClass;
use crate::kernel::event::EventStreamBus;
use crate::kernel::event::NullSubscriber;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

/// The source that the stream reports in its own debug events.
const LOG_SOURCE: &str = "EventStream";

/// The class the ported debug events report, standing in for the `Class` of the
/// stream that Pekko names.
const DEBUG_LOG_CLASS: i32 = 0;

/// The name of the handle that watches the subscribers of the stream.
const UNSUBSCRIBER_NAME: &str = "eventStreamUnsubscriber";

/// The interval that names one unsubscriber apart from the next.
static UNSUBSCRIBER_ID: AtomicUsize = AtomicUsize::new(0);

/// The name of the handle that turns unhandled messages into debug events.
const UNHANDLED_FORWARDER_NAME: &str = "UnhandledMessageForwarder";

/// A notice that asks the executor to register or drop the watch on a
/// subscriber, delivered through the shard boundary.
///
/// The stream posts this instead of watching at once, so subscribing
/// never borrows the executor: a subscription made from inside an actor,
/// or from another thread while the executor is lent, cannot panic on
/// the borrow. The executor reads the subscription table again when the
/// notice is delivered and only then watches or unwatches.
pub(crate) struct UnsubscriberNotice {
  /// The unsubscriber that watches the subscriber.
  pub(crate) unsubscriber: ActorRef,
  /// The subscriber the notice is about.
  pub(crate) subscriber: ActorRef,
  /// Whether the notice registers a subscription (`true`) or reports
  /// one that may have ended (`false`).
  pub(crate) register: bool,
  /// The subscription table the executor rechecks at delivery.
  pub(crate) bus: EventStreamBusWeak,
}

/// The event stream of an actor system.
///
/// Mirrors `org.apache.pekko.event.EventStream`: a subscriber registers for a
/// channel and receives every event whose class is that channel or a declared
/// subclass of it. A subscription to [`EventClass::any`] receives every event.
/// Cloning the handle shares the subscribers, as reaching the stream of the
/// system does in Pekko.
///
/// The stream is a value of the system rather than an actor. A publish hands
/// the concrete event to each subscriber through its handle, so a subscriber
/// can recover the event's type, which is what a test probe does with the debug
/// events of an event bus.
///
/// Besides the subscription table, the stream owns the pieces that Pekko starts
/// during `ActorSystem` start-up: the unsubscriber that watches subscribers, the
/// default loggers and their level, and the forwarder for unhandled messages.
/// The unsubscriber of a system's stream starts during the system's
/// start-up; the loggers and the forwarder still start on request,
/// because the goal does not read the configuration text that turns
/// them on.
#[derive(Clone)]
pub struct EventStream {
  system: WeakActorSystem,
  bus: EventStreamBus,
  debug: bool,
  boundary: Option<Arc<dyn ShardBoundary>>,
  setup: Arc<spin::Mutex<StreamSetup>>,
}

impl EventStream {
  /// Creates a stream for `system` with the built-in log classes declared.
  ///
  /// Mirrors `EventStream(sys, debug)`: `debug` decides whether the stream
  /// publishes a debug event for the life cycle of its subscribers. The stream
  /// starts with `Error`, `Warning`, `Info`, and `Debug` declared as subclasses
  /// of `dyn LogEvent`. A subscription to `EventClass::of::<dyn LogEvent>()`
  /// receives those four types and any additional child types you explicitly
  /// register with [`Self::declare_subclass`]. A stream owned by a system and
  /// one made directly both get these links, and clones share them.
  pub fn new(system: WeakActorSystem, debug: bool) -> Self {
    // The boundary is taken once, here: the handle the system was
    // created with holds it in weak form, so taking it never borrows
    // the executor, and a stream made on another thread while the
    // executor runs cannot panic on that borrow. A system that is
    // already gone leaves the stream without a boundary, and a stream
    // whose system goes away keeps the boundary it took, whose posts
    // are discarded once the boundary is closed.
    let boundary = system.shard_boundary();
    let bus = EventStreamBus::new();
    bus.set_debug(debug);
    let stream = Self { system, bus, debug, boundary, setup: Arc::new(spin::Mutex::new(StreamSetup::new())) };
    // The four log levels are subclasses of the `dyn LogEvent` channel, as
    // Pekko's `Logging` class hierarchy declares. Registering them here gives
    // both a system-owned stream and a directly made one the same links before
    // any subscriber can arrive.
    stream.declare_subclass::<Error, dyn LogEvent>();
    stream.declare_subclass::<Warning, dyn LogEvent>();
    stream.declare_subclass::<Info, dyn LogEvent>();
    stream.declare_subclass::<Debug, dyn LogEvent>();
    stream
  }

  /// Publishes `event` to every subscriber of the class of `E`.
  ///
  /// Mirrors `EventStream.publish`: each matching subscriber receives the
  /// event. The event keeps its concrete type on the way, so a subscriber can
  /// name `E` and recover it.
  pub fn publish<E: Any + Send + Sync>(&self, event: E) {
    self.bus.publish(event);
  }

  /// Keeps callbacks from extending the lifetime of this stream's subscribers.
  pub(crate) fn downgrade(&self) -> EventStreamBusWeak {
    self.bus.downgrade()
  }

  /// Subscribes `subscriber` to `event_class`.
  ///
  /// Mirrors `EventStream.subscribe`: the first subscription answers `true` and
  /// a repeated one answers `false` without registering again. With debugging
  /// on it publishes the subscription as a debug event. Whether debugging
  /// is on or not, it tells the unsubscriber, when one is running, so the
  /// unsubscriber watches the subscriber and the subscription ends when
  /// the subscriber terminates; a repeated subscription tells it again.
  ///
  /// # Errors
  ///
  /// Returns [`NullSubscriber`] when `subscriber` is `None`, which is the
  /// `IllegalArgumentException` Pekko throws for a null subscriber.
  pub fn subscribe(&self, subscriber: Option<ActorRef>, event_class: EventClass) -> Result<bool, NullSubscriber> {
    let Some(subscriber) = subscriber else {
      return Err(NullSubscriber);
    };
    if self.debug {
      let subscribing = format!("subscribing {} to channel {}", subscriber.path(), event_class);
      self.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, &subscribing));
    }
    let added = self.bus.subscribe(Some(subscriber.clone()), event_class)?;
    self.register_with_unsubscriber(&subscriber);
    Ok(added)
  }

  /// Removes the subscription of `subscriber` from `event_class`.
  ///
  /// Mirrors `EventStream.unsubscribe`: the call answers whether the table
  /// changed, publishes the removal as a debug event, and stops watching the
  /// subscriber when it no longer holds any subscription.
  ///
  /// # Errors
  ///
  /// Returns [`NullSubscriber`] when `subscriber` is `None`.
  pub fn unsubscribe(&self, subscriber: Option<ActorRef>, event_class: EventClass) -> Result<bool, NullSubscriber> {
    let Some(subscriber) = subscriber else {
      return Err(NullSubscriber);
    };
    let changed = self.bus.unsubscribe(&subscriber, event_class);
    if self.debug {
      let unsubscribing = format!("unsubscribing {} from channel {}", subscriber.path(), event_class);
      self.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, &unsubscribing));
    }
    self.unregister_if_no_more_subscribed_channels(&subscriber);
    Ok(changed)
  }

  /// Removes every subscription of `subscriber`.
  ///
  /// Mirrors `EventStream.unsubscribe(subscriber)`: it publishes the removal,
  /// then stops watching the subscriber when nothing is left.
  ///
  /// # Errors
  ///
  /// Returns [`NullSubscriber`] when `subscriber` is `None`.
  pub fn unsubscribe_all(&self, subscriber: Option<ActorRef>) -> Result<(), NullSubscriber> {
    let Some(subscriber) = subscriber else {
      return Err(NullSubscriber);
    };
    self.bus.unsubscribe_all(&subscriber);
    if self.debug {
      let unsubscribing = format!("unsubscribing {} from all channels", subscriber.path());
      self.publish(Debug::new(String::from(LOG_SOURCE), DEBUG_LOG_CLASS, &unsubscribing));
    }
    self.unregister_if_no_more_subscribed_channels(&subscriber);
    Ok(())
  }

  /// Records that `Child` is a subclass of `Parent`.
  ///
  /// Rust has no run-time class hierarchy, so a stream declares the links that
  /// Pekko reads from `Class.isAssignableFrom`. `Parent` may be an unsized trait
  /// object, which names one channel for every type declared below it;
  /// [`EventStream::new`] already declares `Error`, `Warning`, `Info`, and
  /// `Debug` under `dyn LogEvent`, so only further event kinds need a call here.
  pub fn declare_subclass<Child: 'static, Parent: ?Sized + 'static>(&self) {
    self.bus.declare_subclass(EventClass::of::<Child>(), EventClass::of::<Parent>());
  }

  /// Starts the handle that watches the subscribers of the stream.
  ///
  /// Mirrors `EventStream.startUnsubscriber`: the handle receives a
  /// `Terminated` for each subscriber it watches and removes that subscriber
  /// from the stream. Starting it a second time changes nothing.
  pub fn start_unsubscriber(&self) {
    if self.setup.lock().unsubscriber.is_some() {
      return;
    }
    let unsubscriber = self.make_unsubscriber_ref();
    self.activate_unsubscriber(unsubscriber);
  }

  /// Creates the handle that watches the subscribers of the stream.
  ///
  /// The handle receives a `Terminated` for each subscriber it watches
  /// and removes that subscriber from the stream. Creating it borrows
  /// the executor, as creating any function reference does; installing
  /// it and registering the subscribers already present do not.
  fn make_unsubscriber_ref(&self) -> ActorRef {
    let bus = self.bus.clone();
    let debug = self.debug;
    let name = format!("{UNSUBSCRIBER_NAME}-{}", UNSUBSCRIBER_ID.fetch_add(1, Ordering::Relaxed));
    self.system.function_ref(&name, move |_sender: &ActorRef, message: Message| {
      let Some(terminated) = message.downcast_ref::<Terminated>() else {
        return;
      };
      let target = terminated.target().clone();
      bus.unsubscribe_all(&target);
      if debug {
        let unsubscribing = format!("unsubscribing {} from all channels", target.path());
        bus.publish(Debug::new(String::from(UNSUBSCRIBER_NAME), DEBUG_LOG_CLASS, &unsubscribing));
      }
      if debug && !bus.has_subscriptions(&target) {
        let unwatching = format!("unwatching {}, since has no subscriptions", target.path());
        bus.publish(Debug::new(String::from(UNSUBSCRIBER_NAME), DEBUG_LOG_CLASS, &unwatching));
      }
    })
  }

  /// Starts the unsubscriber for the system's own start-up.
  ///
  /// Creates and installs the handle and returns it with the
  /// subscribers present at that moment. The caller registers the
  /// watches itself, inside a borrow of the executor it already holds,
  /// before the system is published, so a freshly created system has
  /// no registration notice waiting at its boundary.
  pub(crate) fn start_unsubscriber_at_system_start(&self) -> (ActorRef, Vec<ActorRef>) {
    let unsubscriber = self.make_unsubscriber_ref();
    let subscribers = self.install_unsubscriber(unsubscriber.clone());
    (unsubscriber, subscribers)
  }

  /// Uses `unsubscriber` as the handle that watches subscribers.
  ///
  /// Mirrors `EventStream.initUnsubscriber`: it answers `true` the first time
  /// and `false` when a handle is already installed, which is the state the
  /// double-initialization case observes.
  pub fn init_unsubscriber(&self, unsubscriber: ActorRef) -> bool {
    // A stream made from the handle of a system that is already gone
    // has no system: Pekko answers `false` when `sys` is null
    // (EventStream.scala:105-107), without installing the handle.
    if self.boundary.is_none() {
      return false;
    }
    if self.setup.lock().unsubscriber.is_some() {
      return false;
    }
    self.activate_unsubscriber(unsubscriber);
    true
  }

  /// Starts `loggers` and makes them listen to `level` and every more severe
  /// level.
  ///
  /// Mirrors `LoggingBus.startDefaultLoggers`: each logger receives
  /// `InitializeLogger` and its subscription is set to exactly the channels of
  /// the accepted levels, and `level` is remembered so a later
  /// [`EventStream::set_log_level`] can change the set. The accepted channels
  /// are subscribed and the channels `level` does not accept are unsubscribed,
  /// which is the same dropping side [`EventStream::set_log_level`] uses, so
  /// restarting an already started logger at a lower level leaves the
  /// subscription state a fresh start at that level would have. Applying the
  /// absolute set rather than [`EventStream::set_log_level`]'s difference from
  /// the saved level keeps a `set_log_level` made before any logger started
  /// from leaving the loggers subscribed to nothing.
  pub fn start_default_loggers(&self, loggers: &[ActorRef], level: LogLevel) {
    self.setup.lock().loggers = loggers.to_vec();
    for logger in loggers {
      logger.tell(InitializeLogger::new(self.bus.clone()), logger.clone());
    }
    self.system.run_until_idle();
    for candidate in LOG_LEVELS {
      let class = candidate.event_class();
      if candidate <= level {
        for logger in loggers {
          self.subscribe(Some(logger.clone()), class).ok();
        }
      } else {
        for logger in loggers {
          self.unsubscribe(Some(logger.clone()), class).ok();
        }
      }
    }
    self.setup.lock().log_level = Some(level);
  }

  /// Changes the level that the default loggers listen to.
  ///
  /// Mirrors `LoggingBus.setLogLevel`: a level the loggers did not listen to
  /// before and that the new setting accepts is subscribed, and a level they
  /// listened to and the new setting drops is unsubscribed. `Error < Warning <
  /// Info < Debug`, so a higher setting also accepts the less severe levels.
  pub fn set_log_level(&self, level: LogLevel) {
    let (previous, loggers) = {
      let setup = self.setup.lock();
      (setup.log_level, setup.loggers.clone())
    };
    for candidate in LOG_LEVELS {
      let class = candidate.event_class();
      if previous.is_none_or(|old| candidate > old) && candidate <= level {
        for logger in &loggers {
          self.subscribe(Some(logger.clone()), class).ok();
        }
      }
      if previous.is_some_and(|old| candidate <= old) && candidate > level {
        for logger in &loggers {
          self.unsubscribe(Some(logger.clone()), class).ok();
        }
      }
    }
    self.setup.lock().log_level = Some(level);
  }

  /// Starts the handle that turns unhandled messages into debug events.
  ///
  /// Mirrors the `UnhandledMessageForwarder` that
  /// `LoggingBus.startDefaultLoggers` installs: it subscribes to
  /// [`UnhandledMessage`](crate::kernel::actor::UnhandledMessage) and publishes
  /// a `Debug` that names the sender, the message, and the recipient.
  pub fn start_unhandled_message_forwarder(&self) {
    if self.setup.lock().forwarder_started {
      return;
    }
    self.setup.lock().forwarder_started = true;
    let bus = self.bus.downgrade();
    let forwarder = self.system.function_ref(UNHANDLED_FORWARDER_NAME, move |_sender: &ActorRef, message: Message| {
      let Some(unhandled) = message.downcast_ref::<crate::kernel::actor::UnhandledMessage>() else {
        return;
      };
      let source = unhandled.recipient().path().to_string();
      let message = unhandled.message();
      let message_text = match message.downcast_ref::<&'static str>() {
        | Some(text) => (*text).to_string(),
        | None => match message.downcast_ref::<String>() {
          | Some(text) => text.clone(),
          | None => format!("{message:?}"),
        },
      };
      let text = format!("unhandled message from Actor[{}]: {message_text}", unhandled.sender().path());
      bus.publish(Debug::new(source, unhandled.recipient().unhandled_log_class(), &text));
    });
    self.bus.subscribe(Some(forwarder), EventClass::of::<crate::kernel::actor::UnhandledMessage>()).ok();
  }

  /// Installs `unsubscriber` and registers the subscribers already in
  /// the table with it, one notice each.
  ///
  /// Installing needs no borrow of the executor, so an explicit start
  /// or initialization from inside an actor registers its initial
  /// subscribers the same way a later subscription does.
  fn activate_unsubscriber(&self, unsubscriber: ActorRef) {
    let subscribers = self.install_unsubscriber(unsubscriber.clone());
    for subscriber in subscribers {
      self.notify_unsubscriber(unsubscriber.clone(), &subscriber, true);
    }
  }

  /// Installs `unsubscriber` as the handle that watches subscribers
  /// and returns the subscribers present at that moment.
  ///
  /// The setup guard is released before the table is read, so the
  /// caller can go on to the table, a watch, or a post without holding
  /// it.
  fn install_unsubscriber(&self, unsubscriber: ActorRef) -> Vec<ActorRef> {
    self.setup.lock().unsubscriber = Some(unsubscriber);
    self.bus.subscribers()
  }

  /// Posts the registration notice for `subscriber` to the boundary.
  ///
  /// Posting never borrows the executor, so a subscription made from
  /// inside an actor or from another thread cannot panic on the
  /// borrow. A boundary that is already closed discards the notice,
  /// and a stream without a boundary posts nothing.
  fn notify_unsubscriber(&self, unsubscriber: ActorRef, subscriber: &ActorRef, register: bool) {
    let Some(boundary) = &self.boundary else {
      return;
    };
    let notice = UnsubscriberNotice {
      unsubscriber: unsubscriber.clone(),
      subscriber: subscriber.clone(),
      register,
      bus: self.bus.downgrade(),
    };
    boundary.post(Envelope::new(unsubscriber.clone(), Message::new(notice), unsubscriber));
  }

  fn register_with_unsubscriber(&self, subscriber: &ActorRef) {
    let unsubscriber = self.setup.lock().unsubscriber.clone();
    let Some(unsubscriber) = unsubscriber else {
      return;
    };
    self.notify_unsubscriber(unsubscriber, subscriber, true);
  }

  fn unregister_if_no_more_subscribed_channels(&self, subscriber: &ActorRef) {
    if self.bus.has_subscriptions(subscriber) {
      return;
    }
    let unsubscriber = self.setup.lock().unsubscriber.clone();
    let Some(unsubscriber) = unsubscriber else {
      return;
    };
    self.notify_unsubscriber(unsubscriber, subscriber, false);
  }
}

/// The pieces the stream starts on request, besides its subscribers.
struct StreamSetup {
  unsubscriber: Option<ActorRef>,
  loggers: Vec<ActorRef>,
  log_level: Option<LogLevel>,
  forwarder_started: bool,
}

impl StreamSetup {
  fn new() -> Self {
    Self { unsubscriber: None, loggers: Vec::new(), log_level: None, forwarder_started: false }
  }
}

/// The levels of a log event, from the most severe to the least.
const LOG_LEVELS: [LogLevel; 4] = [LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug];

#[cfg(all(test, feature = "std"))]
mod tests {
  use std::process::Command;

  use super::EventStream;
  use crate::adaptor::ChannelBoundary;
  use crate::kernel::actor_ref::ActorRef;
  use crate::kernel::actor_system::ActorSystem;
  use crate::kernel::sync::Arc;

  fn installed_unsubscriber(stream: &EventStream) -> ActorRef {
    stream.setup.lock().unsubscriber.clone().expect("the stream has an unsubscriber")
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
}
