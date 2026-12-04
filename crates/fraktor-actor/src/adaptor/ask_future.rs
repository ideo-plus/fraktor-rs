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

//! The future that an `ask` completes and the `ask` that creates it.

use alloc::sync::{Arc, Weak};
use core::error::Error;
use core::fmt;
use core::sync::atomic::AtomicU64;
use core::sync::atomic::Ordering;
use core::time::Duration;
use std::sync::mpsc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::time::Instant;

use crate::adaptor::{AskError, RevolverSchedulerDriver, SystemClock};
use crate::kernel::actor::{ActorKilledException, ActorSelection, SchedulerSettings, Status, Terminated};
use crate::kernel::actor_path::ActorPath;
use crate::kernel::actor_ref::{next_actor_id, next_actor_ref, ActorRef, SystemRoute};
use crate::kernel::actor_system::{WaitDeadline, WaitDrivers};
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Message;
use crate::kernel::scheduler::{
  Cancellable, FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler,
};
use crate::kernel::timeout::Timeout;

#[cfg(test)]
#[path = "ask_future_test.rs"]
mod tests;

/// The counter that names each temporary reply handle apart from the next.
static NEXT_REPLIER: AtomicU64 = AtomicU64::new(0);

type AskSlot = (Mutex<AskState>, Condvar);
type AskSystemHandler = dyn Fn(SystemMessage, ActorRef) + Send + Sync;

/// Details needed to refer to the replier without owning its reply slot.
struct AskReplier {
  id: u64,
  path: Arc<ActorPath>,
  boundary: Weak<FunctionBoundary>,
  route: Weak<AskSystemHandler>,
}

impl AskReplier {
  fn upgrade(&self) -> Option<ActorRef> {
    let boundary = self.boundary.upgrade()?;
    let route = self.route.upgrade()?;
    Some(ActorRef::for_temporary_reply(self.id, self.path.clone(), boundary, route))
  }
}

/// Work to finish after releasing the reply slot lock.
#[derive(Default)]
struct AskWatchers {
  replier: Option<ActorRef>,
  watchers: Vec<ActorRef>,
  discarded: Vec<PipedRecipient>,
  timeout: Option<Arc<dyn Cancellable>>,
}

/// The piped recipients and forwarded payload produced by the first reply.
type CompletedAsk = (Vec<PipedRecipient>, Message);

/// Owns the ask deadline, its terminal result, and pending success recipients.
///
/// Keeping them under one lock is what makes `pipe_to` and the
/// reply order-independent: whichever arrives second sees the first and makes
/// the send happen exactly once.
struct AskState {
  deadline: AskDeadline,
  outcome: Option<AskOutcome>,
  pending: Vec<PipedRecipient>,
  watchers: Option<Vec<ActorRef>>,
  replier: Option<AskReplier>,
  watch_timeout: Option<Arc<dyn Cancellable>>,
}

#[derive(Clone, Copy)]
enum AskDeadline {
  Unspecified,
  At(Instant),
  BeyondClockRange,
}

impl AskDeadline {
  fn from_timeout(timeout: Timeout) -> Self {
    Instant::now().checked_add(timeout.duration()).map_or(Self::BeyondClockRange, Self::At)
  }

  fn instant(self) -> Option<Instant> {
    match self {
      | Self::At(deadline) => Some(deadline),
      | Self::Unspecified | Self::BeyondClockRange => None,
    }
  }
}

enum AskOutcome {
  Reply { message: Message, received_at: Instant },
  Failed { cause: Arc<dyn Error + Send + Sync>, received_at: Instant },
  TimedOut,
}

/// A recipient waiting for the reply, with the sender to send it from.
struct PipedRecipient {
  recipient: ActorRef,
  sender: ActorRef,
}

impl AskState {
  fn new(deadline: AskDeadline) -> Self {
    Self {
      deadline,
      outcome: None,
      pending: Vec::new(),
      watchers: Some(Vec::new()),
      replier: None,
      watch_timeout: None,
    }
  }

  fn close_watchers(&mut self) -> AskWatchers {
    if let Some(boundary) = self.replier.as_ref().and_then(|replier| replier.boundary.upgrade()) {
      boundary.close();
    }
    let watchers = self.watchers.take().unwrap_or_default();
    let replier = if watchers.is_empty() { None } else { self.replier.as_ref().and_then(AskReplier::upgrade) };
    AskWatchers { replier, watchers, timeout: self.watch_timeout.take(), ..AskWatchers::default() }
  }

  fn expire_if_due(&mut self, now: Instant) -> AskWatchers {
    if self.outcome.is_none() && self.deadline.instant().is_some_and(|deadline| now >= deadline) {
      self.outcome = Some(AskOutcome::TimedOut);
      let mut closed = self.close_watchers();
      closed.discarded = core::mem::take(&mut self.pending);
      return closed;
    }
    AskWatchers::default()
  }

  fn add_watcher(&mut self, watcher: ActorRef) -> bool {
    let Some(watchers) = &mut self.watchers else {
      return true;
    };
    if !watchers.contains(&watcher) {
      watchers.push(watcher);
    }
    false
  }

  fn remove_watcher(&mut self, watcher: &ActorRef) -> Option<ActorRef> {
    let watchers = self.watchers.as_mut()?;
    let index = watchers.iter().position(|registered| registered == watcher)?;
    Some(watchers.remove(index))
  }

  fn wait_deadline(&self, outer: Instant) -> Instant {
    self.deadline.instant().map_or(outer, |deadline| deadline.min(outer))
  }

  fn result_for_wait(&mut self, outer: Instant) -> (Option<Result<Message, AskError>>, AskWatchers) {
    let deadline = self.deadline;
    let expired = self.expire_if_due(Instant::now());
    let Some(outcome) = self.outcome.as_ref() else {
      return (None, expired);
    };
    let result = match outcome {
      // A single driver step can overrun both deadlines. Preserve which
      // deadline came first without changing the ask's terminal result.
      | AskOutcome::TimedOut if deadline.instant().is_some_and(|deadline| outer < deadline) => {
        Some(Err(AskError::WaitTimedOut))
      },
      | AskOutcome::TimedOut => Some(Err(AskError::AskTimedOut)),
      // A deadline-bound ask may accept a reply after this wait has expired.
      // Keep the reply available to any later wait.
      | AskOutcome::Reply { received_at, .. } | AskOutcome::Failed { received_at, .. }
        if !matches!(deadline, AskDeadline::Unspecified) && *received_at > outer =>
      {
        Some(Err(AskError::WaitTimedOut))
      },
      | AskOutcome::Reply { message, .. } => Some(Ok(message.clone())),
      | AskOutcome::Failed { cause, .. } => Some(Err(AskError::Failed(Arc::clone(cause)))),
    };
    (result, expired)
  }

  /// Records the first reply and returns the recipients waiting for it.
  ///
  /// A `Status::success` completes the ask with its inner message, and a
  /// `Status::failure` completes it with the original cause, as
  /// `AskSupport.scala:621-629` does. Later replies are dropped, matching
  /// Pekko's future, which completes once.
  fn complete(&mut self, message: &Message) -> (Option<CompletedAsk>, AskWatchers) {
    let received_at = Instant::now();
    let expired = self.expire_if_due(received_at);
    if self.outcome.is_some() {
      return (None, expired);
    }
    let (outcome, forwarded) = match message.downcast_ref::<Status>() {
      | Some(status) => match status.result() {
        | Ok(inner) => (AskOutcome::Reply { message: inner.clone(), received_at }, inner),
        | Err(cause) => (AskOutcome::Failed { cause, received_at }, message.clone()),
      },
      | None => (AskOutcome::Reply { message: message.clone(), received_at }, message.clone()),
    };
    self.outcome = Some(outcome);
    let watchers = self.close_watchers();
    (Some((core::mem::take(&mut self.pending), forwarded)), watchers)
  }

  /// Returns the reply if it has already arrived, otherwise queues `recipient`.
  fn pipe(&mut self, recipient: ActorRef, sender: ActorRef) -> (Option<Message>, AskWatchers) {
    let expired = self.expire_if_due(Instant::now());
    let message = match self.outcome.as_ref() {
      | Some(AskOutcome::Reply { message, .. }) => Some(message.clone()),
      | Some(AskOutcome::Failed { cause, .. }) => Some(Message::new(Status::from_cause_arc(Arc::clone(cause)))),
      | Some(AskOutcome::TimedOut) => None,
      | None => {
        self.pending.push(PipedRecipient { recipient, sender });
        None
      },
    };
    (message, expired)
  }
}

fn complete_ask(slot: &AskSlot, message: Message) {
  let (completed, watchers) = {
    let mut guard = lock(&slot.0);
    let completed = guard.complete(&message);
    slot.1.notify_all();
    completed
  };
  notify_ask_watchers(watchers);
  if let Some((pending, forwarded)) = completed {
    for PipedRecipient { recipient, sender } in pending {
      recipient.tell(forwarded.clone(), sender);
    }
  }
}

fn notify_ask_watchers(closed: AskWatchers) {
  if let Some(timeout) = closed.timeout {
    timeout.cancel();
  }
  if let Some(watchee) = closed.replier {
    for watcher in closed.watchers {
      notify_ask_watcher(&watchee, &watcher);
    }
  }
  drop(closed.discarded);
}

fn notify_ask_watcher(watchee: &ActorRef, watcher: &ActorRef) {
  // A function watcher can call user code on this thread.
  drop(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
    watchee.notify_temporary_reply_termination(watcher);
  })));
}

fn watch_timeout_delivery() -> &'static mpsc::Sender<AskWatchers> {
  static DELIVERY: OnceLock<mpsc::Sender<AskWatchers>> = OnceLock::new();
  DELIVERY.get_or_init(|| {
    let (sender, receiver) = mpsc::channel();
    let receiver = Arc::new(Mutex::new(receiver));
    for _ in 0..2 {
      let receiver = receiver.clone();
      std::thread::Builder::new()
        .name(String::from("fraktor-ask-death-watch"))
        .spawn(move || loop {
          let next = lock(&receiver).recv();
          let Ok(closed) = next else {
            break;
          };
          drop(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| notify_ask_watchers(closed))));
        })
        .expect("failed to start ask DeathWatch delivery");
    }
    sender
  })
}

fn schedule_watch_timeout(slot: &Arc<AskSlot>, deadline: Instant) -> Arc<dyn Cancellable> {
  static SCHEDULER: OnceLock<(Arc<LightArrayRevolverScheduler>, RevolverSchedulerDriver)> = OnceLock::new();
  let settings = SchedulerSettings::defaults();
  let (scheduler, _) = SCHEDULER.get_or_init(|| {
    let scheduler = Arc::new(LightArrayRevolverScheduler::new(settings, Arc::new(SystemClock::new())));
    (scheduler.clone(), RevolverSchedulerDriver::start(scheduler))
  });
  // A positive delay keeps scheduling from running the callback inline under the slot lock.
  let delay = deadline.saturating_duration_since(Instant::now()).clamp(settings.tick_duration(), settings.max_delay());
  let slot = Arc::downgrade(slot);
  let delivery = watch_timeout_delivery();
  let task = FnSchedulerTask::new(move || {
    if let Some(slot) = slot.upgrade() {
      let (expired, previous_timeout) = {
        let mut state = lock(&slot.0);
        let expired = state.expire_if_due(Instant::now());
        let previous = if state.outcome.is_none() && state.watchers.is_some() {
          state.watch_timeout.replace(schedule_watch_timeout(&slot, deadline))
        } else {
          None
        };
        slot.1.notify_all();
        (expired, previous)
      };
      drop(previous_timeout);
      if expired.timeout.is_some() {
        delivery.send(expired).expect("ask DeathWatch delivery remains available");
      }
    }
  });
  scheduler
    .schedule_once(delay, Arc::new(task), Arc::new(InlineTaskExecutor::new()))
    .expect("the ask timeout scheduler is live and the delay fits its range")
}

/// The outcome of an `ask`, readable from the thread that waits for it.
///
/// Mirrors `org.apache.pekko.pattern.ask`, which pairs each question with a
/// temporary actor and completes a `Future` when the reply arrives. The port
/// uses a temporary function reference as the sender and stores the reply in a
/// slot that the waiting thread observes. The slot lives in the adaptor
/// because waiting across threads needs `Mutex` and `Condvar`, which the
/// kernel may not use.
pub struct AskFuture {
  slot: Arc<AskSlot>,
  /// The contexts whose waits may drive the recipient's system, when the
  /// recipient reaches them.
  wait_drivers: Option<Arc<WaitDrivers>>,
}

impl AskFuture {
  fn new(slot: Arc<AskSlot>, wait_drivers: Option<Arc<WaitDrivers>>) -> Self {
    Self { slot, wait_drivers }
  }

  /// Returns whether the ask has completed with a reply, a failure, or a timeout.
  pub fn is_completed(&self) -> bool {
    let (completed, expired) = {
      let mut guard = lock(&self.slot.0);
      let expired = guard.expire_if_due(Instant::now());
      (guard.outcome.is_some(), expired)
    };
    notify_ask_watchers(expired);
    completed
  }

  /// Waits for the reply using `max` as the waiting limit.
  ///
  /// # Panics
  ///
  /// Panics if the wait or the ask expires before a reply is returned.
  pub fn await_result(&self, max: Duration) -> Message {
    match self.try_await_result(max) {
      | Ok(message) => message,
      | Err(AskError::WaitTimedOut) => panic!("timeout ({max:?}) during ask while waiting for a reply"),
      | Err(AskError::AskTimedOut) => panic!("ask deadline expired while waiting for a reply"),
      | Err(AskError::Failed(cause)) => panic!("ask failed: {cause}"),
    }
  }

  /// Waits for a reply and distinguishes the ask deadline from the wait limit.
  ///
  /// A wait timeout does not cancel the ask. When an ask has its own deadline,
  /// a reply that arrives after this wait's limit can still be read by a later wait.
  /// If this wait drives the actor, it can only return after the current step finishes.
  pub fn try_await_result(&self, max: Duration) -> Result<Message, AskError> {
    let deadline = Instant::now() + max;
    if let Some(wait_drivers) = &self.wait_drivers {
      let remaining = deadline.saturating_duration_since(Instant::now());
      wait_drivers.drive_until(WaitDeadline::after(remaining), || self.is_completed());
    }
    let (result, expired) = {
      let mut guard = lock(&self.slot.0);
      loop {
        let (result, expired) = guard.result_for_wait(deadline);
        if let Some(result) = result {
          break (result, expired);
        }
        let now = Instant::now();
        if now >= deadline {
          break (Err(AskError::WaitTimedOut), expired);
        }
        let remaining = guard.wait_deadline(deadline).saturating_duration_since(now);
        let (next, _) = self.slot.1.wait_timeout(guard, remaining).unwrap_or_else(|poisoned| poisoned.into_inner());
        guard = next;
      }
    };
    notify_ask_watchers(expired);
    result
  }

  /// Sends the reply to `recipient` once it arrives.
  ///
  /// Mirrors `org.apache.pekko.pattern.PipeToSupport.pipeTo`: the reply is
  /// forwarded from `recipient`'s perspective as a message, and a reply that
  /// already arrived is sent at once. Pekko defaults the sender to
  /// `ActorRef.noSender`, so a recipient that replies reaches dead letters; the
  /// port uses a no-op reference for the same effect.
  pub fn pipe_to(&self, recipient: ActorRef) {
    let sender = recipient.replier("pipe", |_sender: &ActorRef, _message: Message| {});
    let (message, expired) = lock(&self.slot.0).pipe(recipient.clone(), sender.clone());
    notify_ask_watchers(expired);
    if let Some(message) = message {
      recipient.tell(message, sender);
    }
  }
}

impl fmt::Debug for AskFuture {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("AskFuture").field("completed", &self.is_completed()).finish()
  }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl ActorRef {
  /// Sends `message` and waits for the first reply addressed to the sender.
  ///
  /// Mirrors `org.apache.pekko.pattern.AskableActorRef.?`: a temporary reply
  /// handle is the sender, the question is sent with it, and the returned
  /// future completes when the actor replies to that sender. The temporary
  /// handle is a function reference, so the reply fills the slot before the
  /// replying actor returns, which is why the caller can observe completion
  /// straight after the send.
  pub fn ask<M: core::any::Any + Send + Sync>(&self, message: M) -> AskFuture {
    self.start_ask(message, AskDeadline::Unspecified)
  }

  /// Sends a question whose result expires after `timeout`, independently
  /// of how long any caller waits for it.
  ///
  /// A deadline beyond the range of [`Instant`] does not expire within the
  /// clock's range. Each caller's waiting limit still applies.
  pub fn ask_with_timeout<M: core::any::Any + Send + Sync>(&self, message: M, timeout: Timeout) -> AskFuture {
    self.start_ask(message, AskDeadline::from_timeout(timeout))
  }

  fn start_ask<M: core::any::Any + Send + Sync>(&self, message: M, deadline: AskDeadline) -> AskFuture {
    self.start_ask_with(deadline, |replier| self.tell(Message::new(message), replier))
  }

  fn start_ask_with(&self, deadline: AskDeadline, send: impl FnOnce(ActorRef)) -> AskFuture {
    let slot = Arc::new((Mutex::new(AskState::new(deadline)), Condvar::new()));
    let reply = slot.clone();
    let handler = move |_sender: &ActorRef, reply_message: Message| complete_ask(&reply, reply_message);
    let name = alloc::format!("ask-${}", NEXT_REPLIER.fetch_add(1, Ordering::Relaxed));
    let root = self.path().root().clone();
    let path = Arc::new(ActorPath::from_root(root).with_child("temp").with_child(&name));
    let fn_boundary = Arc::new(FunctionBoundary::new(Arc::new(handler)));
    let watch_slot = slot.clone();
    let system_route: SystemRoute = Arc::new(move |sys_message, recipient| match sys_message {
      | SystemMessage::Watch { watchee, watcher } => {
        if watchee == recipient && watcher != recipient {
          let (expired, already_closed) = {
            let mut guard = lock(&watch_slot.0);
            let expired = guard.expire_if_due(Instant::now());
            let already_closed = guard.add_watcher(watcher.clone());
            if !already_closed && guard.watch_timeout.is_none() {
              if let Some(deadline) = guard.deadline.instant() {
                guard.watch_timeout = Some(schedule_watch_timeout(&watch_slot, deadline));
              }
            }
            (expired, already_closed)
          };
          notify_ask_watchers(expired);
          if already_closed {
            notify_ask_watcher(&watchee, &watcher);
          }
        }
      },
      | SystemMessage::Unwatch { watchee, watcher } => {
        if watchee == recipient && watcher != recipient {
          let removed = lock(&watch_slot.0).remove_watcher(&watcher);
          drop(removed);
        }
      },
      | SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated } => {
        recipient
          .send_message(Message::new(Terminated::new(actor.clone(), existence_confirmed, address_terminated)), actor);
      },
      | SystemMessage::Terminate => {
        complete_ask(&watch_slot, Message::new(Status::failure(ActorKilledException::new("Stopped"))));
      },
      | _ => {},
    });
    let boundary = Arc::downgrade(&fn_boundary);
    let route = Arc::downgrade(&system_route);
    let id = next_actor_id();
    let replier = ActorRef::for_temporary_reply(id, path.clone(), fn_boundary, system_route);
    lock(&slot.0).replier = Some(AskReplier { id, path, boundary, route });
    let wait_drivers = self.wait_drivers();
    send(replier);
    AskFuture::new(slot, wait_drivers)
  }

  fn replier<H>(&self, tag: &str, handler: H) -> ActorRef
  where
    H: Fn(&ActorRef, Message) + Send + Sync + 'static,
  {
    let name = alloc::format!("{tag}-${}", NEXT_REPLIER.fetch_add(1, Ordering::Relaxed));
    let root = self.path().root().clone();
    let path = ActorPath::from_root(root).with_child("temp").with_child(&name);
    let boundary: Arc<dyn ShardBoundary> = Arc::new(FunctionBoundary::new(Arc::new(handler)));
    next_actor_ref(path, boundary)
  }
}

impl ActorSelection {
  /// Sends `message` to this selection and waits for the first reply addressed
  /// to the temporary sender.
  ///
  /// Mirrors `org.apache.pekko.pattern.AskableActorSelection.?`: a temporary
  /// reply handle is passed as the sender to [`ActorSelection::tell`], and the
  /// returned future completes when the first matching actor replies.
  pub fn ask<M: core::any::Any + Send + Sync>(&self, message: M) -> AskFuture {
    self.anchor().start_ask_with(AskDeadline::Unspecified, |replier| self.tell(message, replier))
  }

  /// Sends a question to this selection whose result expires after `timeout`,
  /// independently of how long any caller waits for it.
  ///
  /// A zero timeout expires immediately and skips message delivery.
  /// A deadline beyond the range of [`Instant`] does not expire within the
  /// clock's range. Each caller's waiting limit still applies.
  pub fn ask_with_timeout<M: core::any::Any + Send + Sync>(&self, message: M, timeout: Timeout) -> AskFuture {
    self.anchor().start_ask_with(AskDeadline::from_timeout(timeout), |replier| {
      if !timeout.duration().is_zero() {
        self.tell(message, replier);
      }
    })
  }
}
