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

use alloc::boxed::Box;
use alloc::sync::{Arc, Weak};
use core::error::Error;
use core::fmt;
use core::sync::atomic::AtomicU64;
use core::sync::atomic::Ordering;
use core::task::Waker;
use core::time::Duration;

use super::ask_timer;
use crate::adaptor::AskError;
use crate::kernel::actor::{ActorKilledException, ActorSelection, Status, Terminated};
use crate::kernel::actor_path::ActorPath;
use crate::kernel::actor_ref::{next_actor_id, next_actor_ref, ActorRef, SystemRoute};
use crate::kernel::actor_system::{SignalWaker, WaitDeadline, WaitDrivers};
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Message;
use crate::kernel::scheduler::Cancellable;
use crate::kernel::timeout::Timeout;

#[cfg(test)]
#[path = "ask_future_test.rs"]
mod tests;

/// Reads the execution host's wait clock, on which every ask deadline and
/// reply time is taken. A host without one reads zero, and a deadline taken on
/// it is zero too, so it has passed at once, as a wait's limit has on such a
/// host (`WaitDeadline::NoClock`).
fn now() -> Duration {
  fraktor_actor_port::execution_host().wait_time().unwrap_or(Duration::ZERO)
}

/// The counter that names each temporary reply handle apart from the next.
static NEXT_REPLIER: AtomicU64 = AtomicU64::new(0);

/// The reply slot of one ask, under the kernel's lock. The waits that sleep
/// until it changes keep their wakers in its state.
type AskSlot = spin::Mutex<AskState>;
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
  wakers: Vec<Waker>,
}

#[derive(Clone, Copy)]
enum AskDeadline {
  Unspecified,
  At(Duration),
  BeyondClockRange,
}

impl AskDeadline {
  fn from_timeout(timeout: Timeout) -> Self {
    match fraktor_actor_port::execution_host().wait_time() {
      | Some(now) => now.checked_add(timeout.duration()).map_or(Self::BeyondClockRange, Self::At),
      | None => Self::At(Duration::ZERO),
    }
  }

  fn instant(self) -> Option<Duration> {
    match self {
      | Self::At(deadline) => Some(deadline),
      | Self::Unspecified | Self::BeyondClockRange => None,
    }
  }
}

enum AskOutcome {
  Reply { message: Message, received_at: Duration },
  Failed { cause: Arc<dyn Error + Send + Sync>, received_at: Duration },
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
      wakers: Vec::new(),
    }
  }

  /// Lets `waker` wake a wait that sleeps until the state changes.
  fn register(&mut self, waker: &Waker) {
    if !self.wakers.iter().any(|registered| registered.will_wake(waker)) {
      self.wakers.push(waker.clone());
    }
  }

  /// Drops `waker` when its wait ends, so waits that poll do not pile up.
  fn forget(&mut self, waker: &Waker) {
    self.wakers.retain(|registered| !registered.will_wake(waker));
  }

  /// Takes the wakers of the waits that sleep, to wake them once the lock is
  /// released.
  fn take_wakers(&mut self) -> Vec<Waker> {
    core::mem::take(&mut self.wakers)
  }

  fn close_watchers(&mut self) -> AskWatchers {
    if let Some(boundary) = self.replier.as_ref().and_then(|replier| replier.boundary.upgrade()) {
      boundary.close();
    }
    let watchers = self.watchers.take().unwrap_or_default();
    let replier = if watchers.is_empty() { None } else { self.replier.as_ref().and_then(AskReplier::upgrade) };
    AskWatchers { replier, watchers, timeout: self.watch_timeout.take(), ..AskWatchers::default() }
  }

  fn expire_if_due(&mut self, now: Duration) -> AskWatchers {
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

  fn wait_deadline(&self, outer: Duration) -> Duration {
    self.deadline.instant().map_or(outer, |deadline| deadline.min(outer))
  }

  fn result_for_wait(&mut self, outer: Duration) -> (Option<Result<Message, AskError>>, AskWatchers) {
    let deadline = self.deadline;
    let expired = self.expire_if_due(now());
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
    let received_at = now();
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
    let expired = self.expire_if_due(now());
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
  let ((completed, watchers), wakers) = {
    let mut guard = slot.lock();
    let completed = guard.complete(&message);
    (completed, guard.take_wakers())
  };
  wake_all(wakers);
  notify_ask_watchers(watchers);
  if let Some((pending, forwarded)) = completed {
    for PipedRecipient { recipient, sender } in pending {
      recipient.tell(forwarded.clone(), sender);
    }
  }
}

fn wake_all(wakers: Vec<Waker>) {
  for waker in wakers {
    waker.wake();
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

fn schedule_watch_timeout(slot: &Arc<AskSlot>, deadline: Duration) -> Arc<dyn Cancellable> {
  let delay = deadline.saturating_sub(now());
  let slot = Arc::downgrade(slot);
  ask_timer::schedule(
    delay,
    Box::new(move || {
      if let Some(slot) = slot.upgrade() {
        let (expired, previous_timeout, wakers) = {
          let mut state = slot.lock();
          let expired = state.expire_if_due(now());
          let previous = if state.outcome.is_none() && state.watchers.is_some() {
            state.watch_timeout.replace(schedule_watch_timeout(&slot, deadline))
          } else {
            None
          };
          (expired, previous, state.take_wakers())
        };
        wake_all(wakers);
        drop(previous_timeout);
        if expired.timeout.is_some() {
          ask_timer::deliver(Box::new(move || notify_ask_watchers(expired)));
        }
      }
    }),
  )
}

/// The outcome of an `ask`, readable from the thread that waits for it.
///
/// Mirrors `org.apache.pekko.pattern.ask`, which pairs each question with a
/// temporary actor and completes a `Future` when the reply arrives. The port
/// uses a temporary function reference as the sender and stores the reply in a
/// slot that the waiting thread observes. The slot lives in the adaptor
/// because waiting across threads needs the host's signal, which the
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
      let mut guard = self.slot.lock();
      let expired = guard.expire_if_due(now());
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
    let limit = WaitDeadline::after(max);
    let outer = limit.reading();
    if let Some(wait_drivers) = &self.wait_drivers {
      wait_drivers.drive_until(limit, || self.is_completed());
    }
    let sleeper =
      fraktor_actor_port::execution_host().new_wait_signal().map(|signal| Arc::new(SignalWaker::new(signal)));
    let waker = sleeper.as_ref().map_or_else(|| Waker::noop().clone(), |sleeper| Waker::from(Arc::clone(sleeper)));
    let (result, expired) = loop {
      let mut state = self.slot.lock();
      let (result, expired) = state.result_for_wait(outer);
      if let Some(result) = result {
        state.forget(&waker);
        break (result, expired);
      }
      if limit.passed() {
        state.forget(&waker);
        break (Err(AskError::WaitTimedOut), expired);
      }
      state.register(&waker);
      let sleep = WaitDeadline::At(state.wait_deadline(outer));
      drop(state);
      sleep.pause(sleeper.as_ref().map(|sleeper| sleeper.signal()), Duration::MAX);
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
    let (message, expired) = self.slot.lock().pipe(recipient.clone(), sender.clone());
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
  /// A deadline beyond the range of the wait clock does not expire within the
  /// clock's range. Each caller's waiting limit still applies.
  pub fn ask_with_timeout<M: core::any::Any + Send + Sync>(&self, message: M, timeout: Timeout) -> AskFuture {
    self.start_ask(message, AskDeadline::from_timeout(timeout))
  }

  fn start_ask<M: core::any::Any + Send + Sync>(&self, message: M, deadline: AskDeadline) -> AskFuture {
    self.start_ask_with(deadline, |replier| self.tell(Message::new(message), replier))
  }

  fn start_ask_with(&self, deadline: AskDeadline, send: impl FnOnce(ActorRef)) -> AskFuture {
    let slot = Arc::new(spin::Mutex::new(AskState::new(deadline)));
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
            let mut guard = watch_slot.lock();
            let expired = guard.expire_if_due(now());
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
          let removed = watch_slot.lock().remove_watcher(&watcher);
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
    slot.lock().replier = Some(AskReplier { id, path, boundary, route });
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
  /// A deadline beyond the range of the wait clock does not expire within the
  /// clock's range. Each caller's waiting limit still applies.
  pub fn ask_with_timeout<M: core::any::Any + Send + Sync>(&self, message: M, timeout: Timeout) -> AskFuture {
    self.anchor().start_ask_with(AskDeadline::from_timeout(timeout), |replier| {
      if !timeout.duration().is_zero() {
        self.tell(message, replier);
      }
    })
  }
}
