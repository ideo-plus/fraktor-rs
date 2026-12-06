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

//! The protocol of an `ask`: the reply slot, the deadlines, the temporary
//! reply handle and its watchers, and the blocking wait (#931 S9, #949).
//!
//! The kernel keeps the protocol, and the crate that assembles the actor
//! system keeps the public types that wrap it. The deadlines
//! are read on the execution host's wait clock and the waits sleep on its
//! signal, so the protocol uses no standard library. The real-time timer that
//! notifies a watcher at the deadline comes from the caller as an
//! [`AskTimer`]; the public asks pass [`AskTimer::LINKED`], the deadline timer
//! of the port that the final binary links (#948, #931 S10, A2).

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::error::Error;
use core::fmt;
use core::task::Waker;
use core::time::Duration;

use fraktor_actor_port::{deadline_timer, execution_host, DeadlineDecision};
use portable_atomic::{AtomicU64, Ordering};

use crate::kernel::actor::{ActorKilledException, Status, Terminated};
use crate::kernel::actor_path::ActorPath;
use crate::kernel::actor_ref::{next_actor_id, next_actor_ref, ActorRef, SystemRoute};
use crate::kernel::actor_system::{SignalWaker, WaitDeadline, WaitDrivers};
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::executor::{FunctionBoundary, ShardBoundary};
use crate::kernel::message::Message;
use crate::kernel::routing::AskTimeoutException;
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::timeout::Timeout;

#[cfg(test)]
#[path = "ask_protocol_test.rs"]
mod tests;

/// A delivery the ask's timer runs once, outside its own context.
pub(crate) type TimerJob = Box<dyn FnOnce() + Send>;

/// Stops a timer decision that has not run yet.
pub(crate) type TimerCancel = Box<dyn FnOnce() + Send>;

/// What the ask's timer runs at a deadline: it only decides, and hands back
/// the delivery that may call user code.
pub(crate) type TimerDecision = DeadlineDecision;

/// The real-time timer an ask keeps its watchers' deadline with, in the
/// shape of the port's `DeadlineTimer` (#931 S10, A2): it runs a decision at
/// a deadline in its own context, and the delivery the decision hands back
/// elsewhere.
#[derive(Clone, Copy)]
pub(crate) struct AskTimer {
  /// Runs a decision once, after the delay, in real time, and returns what
  /// stops it.
  pub(crate) schedule_after: fn(Duration, TimerDecision) -> TimerCancel,
  /// Reads the clock the ask's deadline and reply times are compared on.
  pub(crate) now: fn() -> Duration,
}

impl AskTimer {
  /// The deadline timer the final binary links, through
  /// `define_execution_host!(Host, deadlines)`. Only the deadline of an ask
  /// with a deadline that is watched or piped reaches it.
  /// It reads the execution host's wait clock.
  pub(crate) const LINKED: Self = Self { schedule_after: schedule_on_the_linked_timer, now };
}

fn schedule_on_the_linked_timer(delay: Duration, decide: TimerDecision) -> TimerCancel {
  deadline_timer().schedule_after(delay, decide)
}

/// Why a wait for an ask's reply returned none.
#[derive(Clone)]
pub(crate) enum AskFailure {
  /// The ask expired without a reply, or its recipient had already been
  /// terminated, and its result is final.
  AskTimedOut(AskTimeoutException),
  /// This wait expired. The ask retains its own result.
  WaitTimedOut,
  /// The ask completed with a failure.
  Failed(Arc<dyn Error + Send + Sync>),
}

/// Reads the execution host's wait clock, on which every ask deadline and
/// reply time is taken. A host without one reads zero, and a deadline taken on
/// it is zero too, so it has passed at once, as a wait's limit has on such a
/// host (`WaitDeadline::NoClock`).
fn now() -> Duration {
  execution_host().wait_time().unwrap_or(Duration::ZERO)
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
  expired: Option<CompletedAsk>,
  timeout: Option<ArmedDeadline>,
  settle: Option<(AskSettle, Result<Message, AskFailure>)>,
}

impl AskWatchers {
  fn is_empty(&self) -> bool {
    self.timeout.is_none() && self.watchers.is_empty() && self.expired.is_none() && self.settle.is_none()
  }
}

/// The piped recipients and forwarded payload produced by the first reply.
type CompletedAsk = (Vec<PipedRecipient>, Message);

/// Owns the ask deadline, its terminal result, and the recipients piped to
/// before it.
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
  deadline_timer: Option<ArmedDeadline>,
  timer: AskTimer,
  wakers: Vec<Waker>,
  /// What runs with the final outcome once the ask settles.
  on_settle: Option<AskSettle>,
}

/// When an ask expires, and the failure it expires with.
#[derive(Clone)]
pub(crate) enum AskDeadline {
  Unspecified,
  At(Duration, AskTimeoutException),
  BeyondClockRange,
}

impl AskDeadline {
  /// The deadline `timeout` from now of an ask to `target` with a message of
  /// type `message_type`.
  pub(crate) fn from_timeout(timeout: Timeout, target: &dyn fmt::Display, message_type: &str) -> Self {
    let deadline = match execution_host().wait_time() {
      | Some(now) => now.checked_add(timeout.duration()),
      | None => Some(Duration::ZERO),
    };
    deadline.map_or(Self::BeyondClockRange, |deadline| {
      Self::At(deadline, AskTimeoutException::timed_out(target, timeout.duration(), message_type))
    })
  }

  fn instant(&self) -> Option<Duration> {
    match self {
      | Self::At(deadline, _) => Some(*deadline),
      | Self::Unspecified | Self::BeyondClockRange => None,
    }
  }
}

enum AskOutcome {
  Reply { message: Message, received_at: Duration },
  Failed { cause: Arc<dyn Error + Send + Sync>, received_at: Duration },
  TimedOut(AskTimeoutException),
}

/// A recipient waiting for the reply, with the sender to send it from.
struct PipedRecipient {
  recipient: ActorRef,
  sender: ActorRef,
}

impl AskState {
  fn new(deadline: AskDeadline, timer: AskTimer) -> Self {
    Self {
      deadline,
      outcome: None,
      pending: Vec::new(),
      watchers: Some(Vec::new()),
      replier: None,
      deadline_timer: None,
      timer,
      wakers: Vec::new(),
      on_settle: None,
    }
  }

  /// Reads the clock of the ask's timer.
  fn now(&self) -> Duration {
    (self.timer.now)()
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
    let settle = self.on_settle.take().zip(self.final_result());
    AskWatchers { replier, watchers, timeout: self.deadline_timer.take(), settle, ..AskWatchers::default() }
  }

  /// The settled outcome as the waits read it, regardless of any wait limit.
  fn final_result(&self) -> Option<Result<Message, AskFailure>> {
    Some(match self.outcome.as_ref()? {
      | AskOutcome::Reply { message, .. } => Ok(message.clone()),
      | AskOutcome::Failed { cause, .. } => Err(AskFailure::Failed(Arc::clone(cause))),
      | AskOutcome::TimedOut(cause) => Err(AskFailure::AskTimedOut(cause.clone())),
    })
  }

  /// Fails the ask with its timeout once `now` reaches the deadline, and
  /// returns the recipients piped to before it with the `Status::failure` to
  /// send them, as `PipeToSupport.scala:32-35` sends a failed future's cause.
  fn expire_if_due(&mut self, now: Duration) -> AskWatchers {
    let expired = match &self.deadline {
      | AskDeadline::At(deadline, cause) if self.outcome.is_none() && now >= *deadline => Some(cause.clone()),
      | _ => None,
    };
    if let Some(cause) = expired {
      let failure = timed_out_failure(&cause);
      self.outcome = Some(AskOutcome::TimedOut(cause));
      let mut closed = self.close_watchers();
      let pending = core::mem::take(&mut self.pending);
      if !pending.is_empty() {
        closed.expired = Some((pending, failure));
      }
      return closed;
    }
    AskWatchers::default()
  }

  /// [`expire_if_due`](Self::expire_if_due) at the time on the clock of the
  /// ask's timer.
  fn expire_if_overdue(&mut self) -> AskWatchers {
    let now = self.now();
    self.expire_if_due(now)
  }

  /// Arms the deadline timer of `slot`, this state's slot, unless it is armed
  /// or the ask has no deadline.
  fn arm_deadline(&mut self, slot: &Arc<AskSlot>) {
    if self.deadline_timer.is_none() {
      if let Some(deadline) = self.deadline.instant() {
        self.deadline_timer = Some(schedule_deadline(slot, deadline, self.timer));
      }
    }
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

  fn result_for_wait(&mut self, outer: Duration) -> (Option<Result<Message, AskFailure>>, AskWatchers) {
    let deadline = self.deadline.instant();
    let unspecified = matches!(self.deadline, AskDeadline::Unspecified);
    let expired = self.expire_if_overdue();
    let Some(outcome) = self.outcome.as_ref() else {
      return (None, expired);
    };
    let result = match outcome {
      // A single driver step can overrun both deadlines. Preserve which
      // deadline came first without changing the ask's terminal result.
      | AskOutcome::TimedOut(_) if deadline.is_some_and(|deadline| outer < deadline) => {
        Some(Err(AskFailure::WaitTimedOut))
      },
      | AskOutcome::TimedOut(cause) => Some(Err(AskFailure::AskTimedOut(cause.clone()))),
      // A deadline-bound ask may accept a reply after this wait has expired.
      // Keep the reply available to any later wait.
      | AskOutcome::Reply { received_at, .. } | AskOutcome::Failed { received_at, .. }
        if !unspecified && *received_at > outer =>
      {
        Some(Err(AskFailure::WaitTimedOut))
      },
      | AskOutcome::Reply { message, .. } => Some(Ok(message.clone())),
      | AskOutcome::Failed { cause, .. } => Some(Err(AskFailure::Failed(Arc::clone(cause)))),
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
    let received_at = self.now();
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

  /// Returns the result to send if the ask has one, otherwise queues
  /// `recipient` and arms the deadline that fails it.
  fn pipe(&mut self, slot: &Arc<AskSlot>, recipient: ActorRef, sender: ActorRef) -> (Option<Message>, AskWatchers) {
    let expired = self.expire_if_overdue();
    let message = match self.outcome.as_ref() {
      | Some(AskOutcome::Reply { message, .. }) => Some(message.clone()),
      | Some(AskOutcome::Failed { cause, .. }) => Some(Message::new(Status::from_cause_arc(Arc::clone(cause)))),
      | Some(AskOutcome::TimedOut(cause)) => Some(timed_out_failure(cause)),
      | None => {
        self.pending.push(PipedRecipient { recipient, sender });
        self.arm_deadline(slot);
        None
      },
    };
    (message, expired)
  }
}

/// The `Status::failure` a piped recipient gets for an ask that timed out.
fn timed_out_failure(cause: &AskTimeoutException) -> Message {
  Message::new(Status::failure(cause.clone()))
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
  if let Some(armed) = closed.timeout {
    armed.stop();
  }
  if let Some(watchee) = closed.replier {
    for watcher in closed.watchers {
      notify_ask_watcher(&watchee, &watcher);
    }
  }
  if let Some((pending, failure)) = closed.expired {
    for PipedRecipient { recipient, sender } in pending {
      // A function recipient can call user code on this thread.
      ignore_unwind(|| recipient.tell(failure.clone(), sender));
    }
  }
  if let Some((settle, result)) = closed.settle {
    settle(result);
  }
}

fn notify_ask_watcher(watchee: &ActorRef, watcher: &ActorRef) {
  // A function watcher can call user code on this thread.
  ignore_unwind(|| watchee.notify_temporary_reply_termination(watcher));
}

/// The slot an armed deadline keeps alive, until the ask ends.
type SlotHold = Arc<spin::Mutex<Option<Arc<AskSlot>>>>;

/// The armed deadline of an ask that is watched or piped: what stops its
/// decision, and the hold through which the decision keeps the slot.
///
/// The hold keeps the slot as Pekko's scheduler keeps the `PromiseActorRef`
/// until its timeout (`AskSupport.scala:727-741`), so an ask whose future was
/// dropped still fails its piped recipients at the deadline. The reply or the
/// expiry empties it, whether or not the timer drops a stopped decision at
/// once.
struct ArmedDeadline {
  cancel: TimerCancel,
  hold: SlotHold,
}

impl ArmedDeadline {
  /// Stops the decision and lets go of the slot.
  fn stop(self) {
    (self.cancel)();
    let slot = self.hold.lock().take();
    drop(slot);
  }
}

/// Arms the deadline of the ask whose slot is `slot`.
fn schedule_deadline(slot: &Arc<AskSlot>, deadline: Duration, timer: AskTimer) -> ArmedDeadline {
  let delay = deadline.saturating_sub((timer.now)());
  let hold: SlotHold = Arc::new(spin::Mutex::new(Some(Arc::clone(slot))));
  let held = Arc::clone(&hold);
  // The decision runs in the timer's context and calls no user code: the
  // notices and the piped failures, which may, go back to the timer as the
  // delivery.
  let decide: TimerDecision = Box::new(move || {
    let slot = held.lock().clone()?;
    let (expired, previous_timeout, wakers) = {
      let mut state = slot.lock();
      let expired = state.expire_if_overdue();
      let previous = if state.outcome.is_none() {
        state.deadline_timer.replace(schedule_deadline(&slot, deadline, timer))
      } else {
        None
      };
      (expired, previous, state.take_wakers())
    };
    wake_all(wakers);
    drop(previous_timeout);
    if !expired.is_empty() {
      let delivery: TimerJob = Box::new(move || notify_ask_watchers(expired));
      Some(delivery)
    } else {
      None
    }
  });
  ArmedDeadline { cancel: (timer.schedule_after)(delay, decide), hold }
}

/// What runs with an ask's final outcome once it settles.
pub(crate) type AskSettle = Box<dyn FnOnce(Result<Message, AskFailure>) + Send>;

/// The protocol's handle on one ask, which the bundle's `AskFuture` wraps.
pub(crate) struct AskHandle {
  slot: Arc<AskSlot>,
  /// The contexts whose waits may drive the recipient's system, when the
  /// recipient reaches them.
  wait_drivers: Option<Arc<WaitDrivers>>,
}

impl AskHandle {
  /// The handle on an ask whose recipient had already been terminated: the
  /// ask failed at once with `cause`, as Pekko's `internalAsk` returns a failed
  /// future for an `isTerminated` recipient.
  pub(crate) fn recipient_terminated(cause: AskTimeoutException) -> Self {
    Self::settled(AskOutcome::TimedOut(cause))
  }

  /// The handle on an ask that failed with `cause` and sent nothing.
  pub(crate) fn not_sent(cause: Arc<dyn Error + Send + Sync>) -> Self {
    Self::settled(AskOutcome::Failed { cause, received_at: now() })
  }

  /// The handle on an ask that has its result already, with no reply address
  /// and so no watcher.
  fn settled(outcome: AskOutcome) -> Self {
    let mut state = AskState::new(AskDeadline::Unspecified, AskTimer::LINKED);
    state.outcome = Some(outcome);
    state.watchers = None;
    Self { slot: Arc::new(spin::Mutex::new(state)), wait_drivers: None }
  }

  /// Returns whether the ask has completed with a reply, a failure, or a
  /// timeout.
  pub(crate) fn is_completed(&self) -> bool {
    let (completed, expired) = {
      let mut guard = self.slot.lock();
      let expired = guard.expire_if_overdue();
      (guard.outcome.is_some(), expired)
    };
    notify_ask_watchers(expired);
    completed
  }

  /// Waits for a reply, at most `max`, and tells the ask's deadline from the
  /// wait's limit. A wait of a context attached to the recipient's system
  /// drives that system; another sleeps on the host's signal until the reply
  /// or the limit.
  pub(crate) fn try_await_result(&self, max: Duration) -> Result<Message, AskFailure> {
    let limit = WaitDeadline::after(max);
    let outer = limit.reading();
    if let Some(wait_drivers) = &self.wait_drivers {
      wait_drivers.drive_until(limit, || self.is_completed());
    }
    let sleeper = execution_host().new_wait_signal().map(|signal| Arc::new(SignalWaker::new(signal)));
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
        break (Err(AskFailure::WaitTimedOut), expired);
      }
      state.register(&waker);
      let sleep = WaitDeadline::At(state.wait_deadline(outer));
      drop(state);
      sleep.pause(sleeper.as_ref().map(|sleeper| sleeper.signal()), Duration::MAX);
    };
    notify_ask_watchers(expired);
    result
  }

  /// Hands `settle` the ask's final outcome as soon as it settles: with the
  /// reply or failure when one arrives, or with the timeout at the deadline,
  /// which the deadline timer enforces even when nobody reads the ask. A
  /// settled ask stops that timer. Mirrors a callback on the future of Pekko's
  /// `PromiseActorRef`, whose scheduled timeout is cancelled on completion
  /// (`AskSupport.scala:728-744`, `PromiseActorRef.apply`).
  pub(crate) fn on_settle(&self, settle: AskSettle) {
    let settled = {
      let mut state = self.slot.lock();
      match state.final_result() {
        | Some(result) => Some((settle, result)),
        | None => {
          state.on_settle = Some(settle);
          state.arm_deadline(&self.slot);
          None
        },
      }
    };
    if let Some((settle, result)) = settled {
      settle(result);
    }
  }

  /// Sends the result to `recipient` once the ask has one, from a no-op
  /// sender.
  pub(crate) fn pipe_to(&self, recipient: ActorRef) {
    let sender = recipient.replier("pipe", |_sender: &ActorRef, _message: Message| {});
    let (message, expired) = self.slot.lock().pipe(&self.slot, recipient.clone(), sender.clone());
    notify_ask_watchers(expired);
    if let Some(message) = message {
      recipient.tell(message, sender);
    }
  }
}

impl ActorRef {
  /// Sends a question through `send`, with a temporary reply handle as its
  /// sender, and returns the protocol's handle on the reply. `timer` keeps the
  /// deadline of the handle's watchers.
  ///
  /// The handle is named `<prefix>$<n>` below `/temp`, as Pekko's
  /// `provider.tempPath(refPathPrefix)` names a `PromiseActorRef`.
  pub(crate) fn start_ask_with(
    &self,
    prefix: &str,
    deadline: AskDeadline,
    timer: AskTimer,
    send: impl FnOnce(ActorRef),
  ) -> AskHandle {
    let slot = Arc::new(spin::Mutex::new(AskState::new(deadline, timer)));
    let reply = slot.clone();
    let handler = move |_sender: &ActorRef, reply_message: Message| complete_ask(&reply, reply_message);
    let name = alloc::format!("{prefix}${}", NEXT_REPLIER.fetch_add(1, Ordering::Relaxed));
    let root = self.path().root().clone();
    let path = Arc::new(ActorPath::from_root(root).with_child("temp").with_child(&name));
    let fn_boundary = Arc::new(FunctionBoundary::new(Arc::new(handler)));
    let watch_slot = slot.clone();
    let system_route: SystemRoute = Arc::new(move |sys_message, recipient| match sys_message {
      | SystemMessage::Watch { watchee, watcher } => {
        if watchee == recipient && watcher != recipient {
          let (expired, already_closed) = {
            let mut guard = watch_slot.lock();
            let expired = guard.expire_if_overdue();
            let already_closed = guard.add_watcher(watcher.clone());
            if !already_closed {
              guard.arm_deadline(&watch_slot);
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
    AskHandle { slot, wait_drivers }
  }

  /// Returns a temporary handle under this handle's root that hands each
  /// message to `handler` on the sender's stack.
  pub(crate) fn replier<H>(&self, tag: &str, handler: H) -> ActorRef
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
