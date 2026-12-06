// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The typed test probe.

use std::{
  collections::VecDeque,
  fmt::Debug,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, MutexGuard,
  },
  time::{Duration, Instant},
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, Terminated},
  system::ActorSystem,
};

use crate::{
  system_driver::SystemDriver,
  test_kit_settings::TestKitSettings,
  test_probe::{probe_command::ProbeCommand, probe_ref::ProbeRef},
};

/// The name a probe's actor takes when the test gives none.
const DEFAULT_PROBE_NAME: &str = "testProbe";

/// The counter that tells the actors of two probes of one name apart.
static TEST_ACTOR_ID: AtomicUsize = AtomicUsize::new(0);

/// An actor a typed test sends messages to and checks what it received.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.scaladsl.TestProbe` as
/// `TestProbeImpl` implements it: an actor below `/system` named
/// `<name>-<n>` queues the messages it receives and the `Terminated` of the
/// actors it watches, and the test takes them from the queues. A wait
/// delivers the system's messages on the test thread until what it waits
/// for arrives or its time is up.
pub struct TestProbe<M: 'static> {
  actor: ActorRef<ProbeCommand<M>>,
  reference: ActorRef<M>,
  queue: Arc<Mutex<VecDeque<M>>>,
  terminations: Arc<Mutex<VecDeque<Terminated>>>,
  driver: SystemDriver,
  settings: TestKitSettings,
}

impl<M: Send + Debug + 'static> TestProbe<M> {
  /// Creates a probe in `system`.
  ///
  /// Mirrors `TestProbe()(system)`.
  pub fn new<S: Send + 'static>(system: &ActorSystem<S>) -> Self {
    Self::named(system, DEFAULT_PROBE_NAME)
  }

  /// Creates a probe in `system` whose actor is named after `name`.
  ///
  /// Mirrors `TestProbe(name)(system)`.
  ///
  /// # Panics
  ///
  /// Panics when the system refuses the probe's actor, as when it has
  /// terminated.
  pub fn named<S: Send + 'static>(system: &ActorSystem<S>, name: &str) -> Self {
    Self::with_settings(system, name, TestKitSettings::new())
  }

  /// Creates a probe as [`Self::named`] does, waiting with `settings`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::named`] does.
  pub fn with_settings<S: Send + 'static>(system: &ActorSystem<S>, name: &str, settings: TestKitSettings) -> Self {
    let queue: Arc<Mutex<VecDeque<M>>> = Arc::default();
    let terminations: Arc<Mutex<VecDeque<Terminated>>> = Arc::default();
    let actor_name = format!("{name}-{}", TEST_ACTOR_ID.fetch_add(1, Ordering::Relaxed) + 1);
    let actor = system
      .system_actor_of(test_actor(Arc::clone(&queue), Arc::clone(&terminations)), &actor_name)
      .unwrap_or_else(|error| panic!("{error}"));
    let reference = ActorRef::new(Arc::new(ProbeRef::new(actor.clone())));
    let driver = SystemDriver::new(system.classic().downgrade());
    Self { actor, reference, queue, terminations, driver, settings }
  }

  /// Returns the reference that sends messages to this probe.
  ///
  /// Mirrors `TestProbe.ref`.
  pub fn actor_ref(&self) -> &ActorRef<M> {
    &self.reference
  }

  /// Waits for the next message for the single-expect default, and returns
  /// it when it equals `expected`.
  ///
  /// Mirrors `TestProbe.expectMessage(obj)`.
  ///
  /// # Panics
  ///
  /// Panics when no message arrives in time, or the next one is another.
  pub fn expect_message(&self, expected: M) -> M
  where
    M: PartialEq,
  {
    self.expect_message_for(self.settings.single_expect_default_timeout(), expected)
  }

  /// Waits for the next message for at most `max`, dilated, and returns it
  /// when it equals `expected`.
  ///
  /// Mirrors `TestProbe.expectMessage(max, obj)`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::expect_message`] does.
  pub fn expect_message_within(&self, max: Duration, expected: M) -> M
  where
    M: PartialEq,
  {
    self.expect_message_for(self.settings.dilated(max), expected)
  }

  /// Mirrors `TestProbeImpl.expectMessage_internal`, with `max` already
  /// dilated.
  fn expect_message_for(&self, max: Duration, expected: M) -> M
  where
    M: PartialEq,
  {
    match self.receive_one(max) {
      | Some(message) if message == expected => message,
      | Some(message) => panic!("expected {expected:?}, found {message:?}"),
      | None => panic!("timeout ({max:?}) during expectMessage while waiting for {expected:?}"),
    }
  }

  /// Waits for the next message for the single-expect default, and returns
  /// it.
  ///
  /// Mirrors `TestProbe.receiveMessage()`.
  ///
  /// # Panics
  ///
  /// Panics when no message arrives in time.
  pub fn receive_message(&self) -> M {
    let max = self.settings.single_expect_default_timeout();
    self
      .receive_one(max)
      .unwrap_or_else(|| panic!("Timeout ({max:?}) during receiveMessage while waiting for message."))
  }

  /// Waits for the next message for at most `max`, dilated, and returns it.
  ///
  /// Mirrors `TestProbe.receiveMessage(max)`.
  ///
  /// # Panics
  ///
  /// Panics when no message arrives in time.
  pub fn receive_message_within(&self, max: Duration) -> M {
    let max = self.settings.dilated(max);
    self
      .receive_one(max)
      .unwrap_or_else(|| panic!("Timeout ({max:?}) during receiveMessage while waiting for message."))
  }

  /// Waits for the next `n` messages, all within the single-expect default,
  /// and returns them.
  ///
  /// Mirrors `TestProbe.receiveMessages(n)`.
  ///
  /// # Panics
  ///
  /// Panics when fewer than `n` messages arrive in time.
  pub fn receive_messages(&self, n: usize) -> Vec<M> {
    let max = self.settings.single_expect_default_timeout();
    let stop = Instant::now() + max;
    (1..=n)
      .map(|x| {
        let timeout = stop.saturating_duration_since(Instant::now());
        self
          .receive_one(timeout)
          .unwrap_or_else(|| panic!("timeout ({max:?}) while expecting {n} messages (got {})", x - 1))
      })
      .collect()
  }

  /// Checks that no message arrives for the expect-no-message default.
  ///
  /// Mirrors `TestProbe.expectNoMessage()`.
  ///
  /// # Panics
  ///
  /// Panics when a message arrives.
  pub fn expect_no_message(&self) {
    self.expect_no_message_for(self.settings.expect_no_message_default_timeout());
  }

  /// Checks that no message arrives for `max`.
  ///
  /// Mirrors `TestProbe.expectNoMessage(max)`, which does not dilate `max`.
  ///
  /// # Panics
  ///
  /// Panics when a message arrives.
  pub fn expect_no_message_within(&self, max: Duration) {
    self.expect_no_message_for(max);
  }

  /// Watches `actor` and waits for the single-expect default for it to stop.
  ///
  /// Mirrors `TestProbe.expectTerminated(actorRef)`.
  ///
  /// # Panics
  ///
  /// Panics when no actor stops in time, or another watched actor stops
  /// first.
  pub fn expect_terminated<U: 'static>(&self, actor: &ActorRef<U>) {
    self.expect_terminated_for(actor, self.settings.single_expect_default_timeout());
  }

  /// Watches `actor` and waits for at most `max`, dilated, for it to stop.
  ///
  /// Mirrors `TestProbe.expectTerminated(actorRef, max)`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::expect_terminated`] does.
  pub fn expect_terminated_within<U: 'static>(&self, actor: &ActorRef<U>, max: Duration) {
    self.expect_terminated_for(actor, self.settings.dilated(max));
  }

  /// Mirrors `TestProbeImpl.expectTerminated_internal`, with `max` already
  /// dilated. Each call watches `actor` again, as the original's sends
  /// `WatchActor` each time.
  fn expect_terminated_for<U: 'static>(&self, actor: &ActorRef<U>, max: Duration) {
    self.actor.tell(ProbeCommand::Watch(actor.to_nothing()));
    let terminations = &self.terminations;
    self.driver.run_until(max, || !lock(terminations).is_empty());
    let Some(terminated) = lock(terminations).pop_front() else {
      panic!("timeout ({max:?}) during expectTerminated waiting for actor [{}] to stop", actor.path());
    };
    assert!(
      terminated.actor_ref() == actor,
      "expected [{}] to stop, but saw [{}] stop",
      actor.path(),
      terminated.actor_ref().path()
    );
  }

  /// Stops the probe's actor.
  ///
  /// Mirrors `TestProbe.stop()`.
  pub fn stop(&self) {
    self.actor.tell(ProbeCommand::Stop);
  }

  fn expect_no_message_for(&self, max: Duration) {
    if let Some(message) = self.receive_one(max) {
      panic!("Received unexpected message {message:?}");
    }
  }

  /// Takes the next message, waiting for at most `max`.
  ///
  /// Mirrors `TestProbeImpl.receiveOne_internal`.
  fn receive_one(&self, max: Duration) -> Option<M> {
    let queue = &self.queue;
    self.driver.run_until(max, || !lock(queue).is_empty());
    lock(queue).pop_front()
  }
}

/// Returns the behavior of a probe's actor.
///
/// Mirrors `TestProbeImpl.testActor`.
fn test_actor<M: Send + 'static>(
  queue: Arc<Mutex<VecDeque<M>>>,
  terminations: Arc<Mutex<VecDeque<Terminated>>>,
) -> Behavior<ProbeCommand<M>> {
  Behaviors::receive_with_signal(
    move |context, command| match command {
      | ProbeCommand::Message(message) => {
        lock(&queue).push_back(message);
        Behaviors::same()
      },
      | ProbeCommand::Watch(actor) => {
        context.watch(&actor);
        Behaviors::same()
      },
      | ProbeCommand::Stop => Behaviors::stopped(),
    },
    move |_, signal| match signal {
      | Signal::Terminated(terminated) => {
        lock(&terminations).push_back(terminated.clone());
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    },
  )
}

fn lock<E>(queue: &Mutex<VecDeque<E>>) -> MutexGuard<'_, VecDeque<E>> {
  queue.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl<M: 'static> Debug for TestProbe<M> {
  fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    write!(formatter, "TestProbe({:?})", self.reference)
  }
}
