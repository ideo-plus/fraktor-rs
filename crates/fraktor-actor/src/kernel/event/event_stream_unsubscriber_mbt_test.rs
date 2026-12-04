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

//! Model-based tests that replay `specs/event_stream_unsubscriber.qnt` traces
//! against a real [`EventStream`] and its unsubscriber via `quint-connect`.
//!
//! Each trace gets a system on a [`HoldingBoundary`], three function references
//! as the subscribers 0 (the listener), 1, and 2, and a stream made on that
//! system whose unsubscriber has not started. The boundary holds back the
//! registration notices of the stream (`pending`) and lets the system see one
//! only when the trace delivers it. Every other envelope goes through at once.
//!
//! The unsubscriber is a function reference, and a function reference runs its
//! handler when a message is posted to it. So the `Terminated` it receives is
//! handled at once, where the model queues it in `terminatedQ` until
//! `deliverTerminated`: of the model's orders, the implementation takes only
//! those in which every `Terminated` is delivered as soon as it is queued. Until the queue is
//! empty the subscription table of the model still holds a subscriber the
//! implementation has already removed.
//!
//! How the actions run, from this module inside `event_stream`:
//!
//! - `listenerSubscribesBeforeStart`: `subscribe` of subscriber 0.
//! - `startUnsubscriber`: `start_unsubscriber`, then the registrations it
//!   posted are delivered in the same step. The system's own start registers
//!   inside the borrow it holds, which the model describes; a stream made
//!   later posts them instead.
//! - `subscribe(t, s)`, `unsubscribe(t, s)`: the table change of the stream,
//!   `bus.subscribe` or `bus.unsubscribe_all`. The notice waits with caller `t`.
//! - `post(t)`: the notice of caller `t`, `register_with_unsubscriber` for a
//!   subscribe and `notify_unsubscriber(.., false)` for an unsubscribe.
//! - `deliverNoticeWith`: the first held notice is let through, and the system
//!   runs until idle.
//! - `deliverTerminated`: nothing; the unsubscriber has already handled it.
//! - `stop(s)`: `ActorSystem::stop` of subscriber `s`, then a run until idle.
//!
//! The compared state, at every step: `started` (the stream has an
//! unsubscriber), `alive`, `watched` (the executor's watch table for the
//! unsubscriber), and `pending` (the notices the boundary holds, in order).
//! `subscribed` (the subscription table) is compared where the model is
//! quiescent (nothing posted or queued and no notice waiting with a caller),
//! for the reason above. `terminatedQ`, `outbox`, `lockedBy`, `panicked`, and
//! `lastAction` are not compared: the replay has one thread, so its lends are
//! never refused.
//!
//! The negative controls replay the spec's three broken steps against the same
//! driver: delivery without the recheck on `Register`, without the recheck on
//! `Unregister`, and a caller that watches at once under the executor's lock
//! (`watchAndUnlockBug` runs the stream's post).

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  string::String,
  vec::Vec,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use super::super::{EventStream, UnsubscriberNotice};
use crate::kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  event::EventClass,
  executor::ShardBoundary,
  message::{Envelope, Message},
  sync::Arc,
  tests::{assert_all_rejected, pick_i64, rejected_as_named, run_mbt, ChannelBoundary},
};
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::WakeSignal;

const SPEC: &str = "specs/event_stream_unsubscriber.qnt";
const SEED: &str = "0x431";
const SAMPLES: usize = 60;
const STEPS: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Kind {
  Register,
  Unregister,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
struct Notice {
  kind: Kind,
  s: i64,
}

#[derive(Deserialize)]
struct SpecState {
  started: bool,
  alive: BTreeSet<i64>,
  subscribed: BTreeSet<i64>,
  watched: BTreeSet<i64>,
  pending: Vec<Notice>,
  #[serde(rename = "terminatedQ")]
  terminated_q: Vec<i64>,
  outbox: BTreeMap<i64, Vec<Notice>>,
  #[serde(rename = "lockedBy")]
  locked_by: i64,
}

#[derive(Debug, Eq, Deserialize)]
#[serde(from = "SpecState")]
struct EventStreamUnsubscriberState {
  started: bool,
  alive: BTreeSet<i64>,
  subscribed: BTreeSet<i64>,
  watched: BTreeSet<i64>,
  pending: Vec<Notice>,
  quiescent: bool,
}

impl From<SpecState> for EventStreamUnsubscriberState {
  fn from(spec: SpecState) -> Self {
    let quiescent = spec.pending.is_empty()
      && spec.terminated_q.is_empty()
      && spec.outbox.values().all(Vec::is_empty)
      && spec.locked_by == 0;
    Self {
      started: spec.started,
      alive: spec.alive,
      subscribed: spec.subscribed,
      watched: spec.watched,
      pending: spec.pending,
      quiescent,
    }
  }
}

impl PartialEq for EventStreamUnsubscriberState {
  fn eq(&self, other: &Self) -> bool {
    self.started == other.started
      && self.alive == other.alive
      && self.watched == other.watched
      && self.pending == other.pending
      && (!(self.quiescent && other.quiescent) || self.subscribed == other.subscribed)
  }
}

/// A boundary that holds back the registration notices until the replay lets
/// one through, and passes everything else to a [`ChannelBoundary`].
struct HoldingBoundary {
  inner: ChannelBoundary,
  held: Mutex<Vec<Envelope>>,
}

impl HoldingBoundary {
  fn held_notices(&self) -> Vec<(bool, ActorRef)> {
    self
      .held
      .lock()
      .iter()
      .filter_map(|envelope| envelope.message().downcast_ref::<UnsubscriberNotice>())
      .map(|notice| (notice.register, notice.subscriber.clone()))
      .collect()
  }

  /// Lets the first held envelope that `select` accepts through. Answers
  /// whether there was one.
  fn release_first(&self, select: impl Fn(&Message) -> bool) -> bool {
    let released = {
      let mut held = self.held.lock();
      held.iter().position(|envelope| select(envelope.message())).map(|index| held.remove(index))
    };
    match released {
      | Some(envelope) => {
        self.inner.post(envelope);
        true
      },
      | None => false,
    }
  }
}

impl ShardBoundary for HoldingBoundary {
  fn monotonic_time(&self) -> Option<core::time::Duration> {
    self.inner.monotonic_time()
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.inner.failure_catcher()
  }

  fn post(&self, envelope: Envelope) {
    let message = envelope.message();
    if message.is::<UnsubscriberNotice>() {
      self.held.lock().push(envelope);
    } else {
      self.inner.post(envelope);
    }
  }

  fn poll(&self) -> Option<Envelope> {
    self.inner.poll()
  }

  fn poll_within(&self, max: core::time::Duration) -> Option<Envelope> {
    self.inner.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.inner.has_pending()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.inner.wake_signal()
  }

  fn close(&self) {
    self.inner.close();
  }
}

struct World {
  system: ActorSystem,
  boundary: Arc<HoldingBoundary>,
  stream: EventStream,
  /// Subscribers 0, 1, and 2, indexed by id.
  subscribers: [ActorRef; 3],
}

impl World {
  fn new() -> Self {
    let boundary = Arc::new(HoldingBoundary { inner: ChannelBoundary::new(), held: Mutex::new(Vec::new()) });
    let mut system = ActorSystem::new("EventStreamUnsubscriberMbt", boundary.clone());
    let subscribers = [0, 1, 2].map(|s| system.function_ref(&format!("subscriber-{s}"), |_: &ActorRef, _: Message| {}));
    system.run_until_idle();
    let stream = EventStream::new(system.downgrade(), false);
    Self { system, boundary, stream, subscribers }
  }

  fn subscriber(&self, s: i64) -> Result<ActorRef> {
    usize::try_from(s)
      .ok()
      .and_then(|index| self.subscribers.get(index).cloned())
      .ok_or_else(|| std::io::Error::other(format!("unexpected subscriber `{s}`")).into())
  }

  fn id_of(&self, subscriber: &ActorRef) -> Result<i64> {
    self
      .subscribers
      .iter()
      .position(|candidate| candidate == subscriber)
      .map(|index| index as i64)
      .ok_or_else(|| std::io::Error::other(format!("unexpected subscriber {}", subscriber.path())).into())
  }

  fn unsubscriber(&self) -> Option<ActorRef> {
    self.stream.setup.lock().unsubscriber.clone()
  }

  fn deliver_first(&mut self, select: impl Fn(&Message) -> bool) -> Result {
    if !self.boundary.release_first(select) {
      return Err(std::io::Error::other("the boundary holds nothing to deliver").into());
    }
    self.system.run_until_idle();
    Ok(())
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

#[derive(Default)]
struct EventStreamUnsubscriberDriver {
  world: Option<World>,
  /// The notice each caller thread has not posted yet.
  outbox: [Option<(Kind, i64)>; 2],
}

impl EventStreamUnsubscriberDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| std::io::Error::other("no stream before init").into())
  }

  fn outbox(&mut self, t: i64) -> Result<&mut Option<(Kind, i64)>> {
    usize::try_from(t - 1)
      .ok()
      .and_then(|index| self.outbox.get_mut(index))
      .ok_or_else(|| std::io::Error::other(format!("unexpected caller `{t}`")).into())
  }

  fn start_unsubscriber(&mut self) -> Result {
    let world = self.world()?;
    world.stream.start_unsubscriber();
    while world.boundary.release_first(|message| message.is::<UnsubscriberNotice>()) {
      world.system.run_until_idle();
    }
    Ok(())
  }

  fn change_table(&mut self, step: &Step, kind: Kind) -> Result {
    let s = pick_i64(step, "s")?;
    let world = self.world()?;
    let subscriber = world.subscriber(s)?;
    match kind {
      | Kind::Register => {
        world
          .stream
          .bus
          .subscribe(Some(subscriber), EventClass::of::<i32>())
          .map_err(|_| std::io::Error::other("the subscriber is not null"))?;
      },
      | Kind::Unregister => world.stream.bus.unsubscribe_all(&subscriber),
    }
    *self.outbox(pick_i64(step, "t")?)? = Some((kind, s));
    Ok(())
  }

  fn post(&mut self, t: i64) -> Result {
    let (kind, s) =
      self.outbox(t)?.take().ok_or_else(|| std::io::Error::other(format!("caller `{t}` holds nothing")))?;
    let world = self.world()?;
    let subscriber = world.subscriber(s)?;
    match kind {
      | Kind::Register => world.stream.register_with_unsubscriber(&subscriber),
      | Kind::Unregister => {
        let unsubscriber = world.unsubscriber().ok_or_else(|| std::io::Error::other("no unsubscriber to notify"))?;
        world.stream.notify_unsubscriber(unsubscriber, &subscriber, false);
      },
    }
    Ok(())
  }
}

impl State<EventStreamUnsubscriberDriver> for EventStreamUnsubscriberState {
  fn from_driver(driver: &EventStreamUnsubscriberDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| std::io::Error::other("no stream before init"))?;
    let unsubscriber = world.unsubscriber();
    let executor = world.system.executor_for_test().executor();
    let mut alive = BTreeSet::new();
    let mut subscribed = BTreeSet::new();
    let mut watched = BTreeSet::new();
    for (id, subscriber) in (0_i64..).zip(world.subscribers.iter()) {
      if !world.system.is_actor_terminated(subscriber) {
        alive.insert(id);
      }
      if world.stream.bus.has_subscriptions(subscriber) {
        subscribed.insert(id);
      }
      if unsubscriber.as_ref().is_some_and(|unsubscriber| executor.is_watching(unsubscriber, subscriber)) {
        watched.insert(id);
      }
    }
    let pending = world
      .boundary
      .held_notices()
      .iter()
      .map(|(register, subscriber)| {
        let kind = if *register { Kind::Register } else { Kind::Unregister };
        world.id_of(subscriber).map(|s| Notice { kind, s })
      })
      .collect::<Result<Vec<_>>>()?;
    let quiescent = pending.is_empty() && driver.outbox.iter().all(Option::is_none);
    Ok(Self { started: unsubscriber.is_some(), alive, subscribed, watched, pending, quiescent })
  }
}

impl Driver for EventStreamUnsubscriberDriver {
  type State = EventStreamUnsubscriberState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => {
        self.world = None;
        self.world = Some(World::new());
        self.outbox = [None, None];
        Ok(())
      },
      | "listenerSubscribesBeforeStart" => {
        let world = self.world()?;
        let listener = world.subscriber(0)?;
        world
          .stream
          .subscribe(Some(listener), EventClass::of::<i32>())
          .map_err(|_| std::io::Error::other("the listener is not null"))?;
        Ok(())
      },
      | "startUnsubscriber" => self.start_unsubscriber(),
      | "subscribe" => self.change_table(step, Kind::Register),
      | "unsubscribe" => self.change_table(step, Kind::Unregister),
      | "post" | "watchAndUnlockBug" => self.post(pick_i64(step, "t")?),
      | "lockToWatchBug" => Ok(()),
      | "deliverNoticeWith" => self.world()?.deliver_first(|message| message.is::<UnsubscriberNotice>()),
      | "deliverTerminated" => Ok(()),
      | "stop" => {
        let s = pick_i64(step, "s")?;
        let world = self.world()?;
        let subscriber = world.subscriber(s)?;
        world.system.stop(&subscriber);
        world.system.run_until_idle();
        Ok(())
      },
      | other => Err(std::io::Error::other(format!("unexpected unsubscriber action `{other}`")).into()),
    }
  }
}

fn assert_rust_rejects(
  step: &str,
  (samples, steps): (usize, usize),
  at: Option<&str>,
  differs: fn(&EventStreamUnsubscriberState, &EventStreamUnsubscriberState) -> bool,
) {
  let config = Config {
    test_name: format!("event_stream_unsubscriber_{step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from(step)),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named(step, EventStreamUnsubscriberDriver::default(), at, differs, |observed| {
    run_test(observed, config)
  })]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_stream_unsubscriber_matches_quint_spec() {
  run_mbt(
    "event_stream_unsubscriber_matches_quint_spec",
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    EventStreamUnsubscriberDriver::default(),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_watch_without_the_register_recheck() {
  // The real executor rechecks before it watches.
  assert_rust_rejects("stepBugNoRegisterRecheck", (SAMPLES, STEPS), None, |model, rust| model.watched != rust.watched);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_unwatch_without_the_unregister_recheck() {
  // The real executor rechecks before it unwatches.
  assert_rust_rejects("stepBugNoUnregisterRecheck", (SAMPLES, STEPS), None, |model, rust| {
    model.watched != rust.watched
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_watch_at_once_under_the_lock() {
  // The real executor posts the notice instead of watching at once.
  assert_rust_rejects("stepBugLockToWatchRegister", (1, 4), Some("watchAndUnlockBug"), |model, rust| {
    model.watched == BTreeSet::from([1])
      && rust.watched.is_empty()
      && model.pending.is_empty()
      && rust.pending == [Notice { kind: Kind::Register, s: 1 }]
  });
}
