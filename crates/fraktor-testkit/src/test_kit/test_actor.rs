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

//! The actor that collects the messages a test expects.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::MutexGuard;

use fraktor_actor_kernel::kernel::actor::DeadLetter;
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_ref::WeakActorRef;
use fraktor_actor_kernel::kernel::message::Message;

use crate::test_kit::AutoPilot;
use crate::test_kit::AutoPilotControl;
use crate::test_kit::ReceivedMessage;

#[cfg(test)]
#[path = "test_actor_test.rs"]
mod tests;

/// The filter that decides which messages the test actor drops.
pub(crate) type Ignore = Box<dyn Fn(&Message) -> bool + Send>;

/// Forwards every message it receives to the queue of the test kit.
///
/// Mirrors `org.apache.pekko.testkit.TestKit.TestActor`. Pekko gives it a
/// dispatcher and a blocking queue; the port keeps the same behaviour in a
/// queue guarded by a mutex, because the test thread reads it while an actor
/// of the system writes it.
///
/// For each message it runs the installed auto pilot first, then consults the
/// ignore filter, and queues the message only when the filter does not drop
/// it. That order matters: a pilot sees every message, while an ignored
/// message never reaches `expectMsg`.
///
/// Pekko keeps the ignore filter in the test actor and changes it with the
/// `SetIgnore` message, so a new filter applies from its place in the mailbox
/// on, and the filter runs inside the actor without any lock. The port sends
/// the new filter through [`Mailbox`] in the same way, and only the thread
/// that handles messages reads or replaces it. The filter is taken out of its
/// slot while it runs, so a filter that installs another filter on the same
/// test actor only appends to the pending list.
///
/// Pekko's test actor handles one message at a time and gives every message to
/// the pilot. The port gets the same order from [`Mailbox`]: a message that
/// arrives while a pilot runs is left pending and handled by the thread that is
/// already in the actor, so it is piloted too instead of being read as "no
/// pilot". The pilot itself runs outside the mailbox lock, so a pilot that
/// sends to the same test actor only appends to the pending list.
pub(crate) struct TestActor {
  mailbox: Mailbox,
  queue: Mutex<Queue>,
  ignore: Mutex<Option<Ignore>>,
}

impl TestActor {
  pub(crate) fn new() -> Self {
    Self {
      mailbox: Mailbox::new(),
      queue: Mutex::new(Queue { messages: VecDeque::new(), stopped: None, taken_before_stop: false }),
      ignore: Mutex::new(None),
    }
  }

  /// Runs the auto pilot on `message`, then queues it unless it is ignored.
  ///
  /// A message that arrives while another thread is handling one is left in the
  /// pending list, so the handling thread pilots it too.
  pub(crate) fn receive(&self, sender: &ActorRef, message: Message) {
    self.offer(Envelope::Received(sender.clone(), message));
  }

  /// Installs the ignore filter from its place in the mailbox on.
  ///
  /// Mirrors `ignoreMsg`, which tells the test actor `SetIgnore`: messages
  /// already pending are still judged by the filter they were sent under.
  pub(crate) fn set_ignore(&self, filter: Ignore) {
    self.offer(Envelope::SetIgnore(filter));
  }

  fn offer(&self, envelope: Envelope) {
    if !self.mailbox.offer(envelope) {
      return;
    }
    self.enter();
  }

  /// Handles every pending message until none is left.
  ///
  /// The guard lowers the handling flag if a pilot panics; on the normal path
  /// `next_or_release` already lowered it, so `finish` keeps `Drop` from doing
  /// it again.
  fn enter(&self) {
    let guard = MailboxGuard::new(&self.mailbox);
    while let Some(envelope) = self.mailbox.next_or_release() {
      match envelope {
        | Envelope::Received(sender, message) => self.handle_one(&sender, message),
        | Envelope::SetIgnore(filter) => *self.lock_ignore() = Some(filter),
      }
    }
    guard.finish();
  }

  /// Handles one message, or sends it to dead letters once the actor has
  /// stopped, as Pekko's mailbox clean-up does with the messages a stopped
  /// actor never processed.
  fn handle_one(&self, sender: &ActorRef, message: Message) {
    let stopped = self.lock_queue().stopped.clone();
    if let Some(stopped) = stopped {
      stopped.send(message, sender.clone());
      return;
    }
    let mut pilot = self.mailbox.take_pilot();
    let Some(active) = pilot.as_mut() else {
      self.enqueue(sender, message);
      return;
    };
    let outcome = active.run(sender, message.clone());
    self.enqueue(sender, message);
    if outcome == AutoPilotControl::KeepRunning {
      self.mailbox.restore_pilot(pilot);
    }
  }

  /// Installs `pilot`, which runs for the next message.
  pub(crate) fn set_auto_pilot(&self, pilot: Box<dyn AutoPilot>) {
    self.mailbox.restore_pilot(Some(pilot));
  }

  /// Takes the oldest queued message.
  ///
  /// Remembers whether it was taken before the actor stopped, so `put_back`
  /// knows whether dead letters have already seen it.
  pub(crate) fn take_next(&self) -> Option<ReceivedMessage> {
    let mut queue = self.lock_queue();
    let taken = queue.messages.pop_front();
    queue.taken_before_stop = taken.is_some() && queue.stopped.is_none();
    taken
  }

  /// Puts `received` back at the head of the queue, so the next wait takes it
  /// first. When the actor stopped while the message was out of the queue,
  /// sends it to dead letters too, as `post_stop` would have done had it found
  /// the message queued. A message taken after the stop has already reached
  /// dead letters, through `post_stop` or `enqueue`, and is not sent again.
  ///
  /// Mirrors the `queue.offerFirst(lastMessage)` with which Pekko's
  /// `receiveWhile` returns the message that ended it.
  pub(crate) fn put_back(&self, received: ReceivedMessage) {
    let stopped = {
      let mut queue = self.lock_queue();
      queue.messages.push_front(received.clone());
      let taken_before_stop = core::mem::take(&mut queue.taken_before_stop);
      queue.stopped.clone().filter(|_| taken_before_stop)
    };
    if let Some(stopped) = stopped {
      stopped.send(received.message().clone(), received.sender().clone());
    }
  }

  /// Sends every queued message to `dead_letters` as a `DeadLetter` addressed
  /// to `self_ref`, keeping the queue as it is.
  ///
  /// Mirrors `TestActor.postStop`, which tells `deadLetters` a
  /// `DeadLetter(m.msg, m.sender, self)` for each element of the queue, with
  /// `m.sender` as the sender. A message still in hand when the actor stops
  /// is queued afterwards; it is sent to dead letters as it is queued, as
  /// Pekko's `postStop` finds it in the queue once `receive` has returned.
  pub(crate) fn post_stop(&self, self_ref: &ActorRef, dead_letters: ActorRef) {
    let stopped = Stopped { self_ref: self_ref.downgrade(), dead_letters };
    let queued: Vec<ReceivedMessage> = {
      let mut queue = self.lock_queue();
      queue.stopped = Some(stopped.clone());
      queue.messages.iter().cloned().collect()
    };
    for received in queued {
      stopped.send(received.message().clone(), received.sender().clone());
    }
  }

  /// Queues `message` unless the ignore filter drops it.
  ///
  /// The filter runs with no lock held. Only the handling thread touches the
  /// slot, so nothing else can install a filter while it is out; a filter that
  /// panics is lost, as Pekko's restart of the test actor resets `ignore`.
  fn enqueue(&self, sender: &ActorRef, message: Message) {
    let filter = self.lock_ignore().take();
    let ignored = filter.as_ref().is_some_and(|filter| filter(&message));
    *self.lock_ignore() = filter;
    if ignored {
      return;
    }
    let stopped = {
      let mut queue = self.lock_queue();
      queue.messages.push_back(ReceivedMessage::new(message.clone(), sender.clone()));
      queue.stopped.clone()
    };
    if let Some(stopped) = stopped {
      stopped.send(message, sender.clone());
    }
  }

  fn lock_queue(&self) -> MutexGuard<'_, Queue> {
    self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn lock_ignore(&self) -> MutexGuard<'_, Option<Ignore>> {
    self.ignore.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }
}

/// What the test actor's mailbox carries: a message, or the `SetIgnore` that
/// replaces the ignore filter.
enum Envelope {
  Received(ActorRef, Message),
  SetIgnore(Ignore),
}

/// The messages the test actor has queued, and where a message goes once the
/// actor has stopped.
///
/// `messages` and `stopped` share one lock, so a message is either in the
/// snapshot `post_stop` takes or is seen as stopped by `enqueue`: whichever
/// side reaches the lock first, the message reaches dead letters exactly once.
/// `taken_before_stop` extends that to the one message the test thread holds
/// between `take_next` and `put_back`.
struct Queue {
  messages: VecDeque<ReceivedMessage>,
  stopped: Option<Stopped>,
  taken_before_stop: bool,
}

/// Where the messages of a stopped test actor go.
#[derive(Clone)]
struct Stopped {
  self_ref: WeakActorRef,
  dead_letters: ActorRef,
}

impl Stopped {
  /// Sends `message` to dead letters as a `DeadLetter` addressed to the
  /// stopped actor, with `sender` as the sender.
  fn send(&self, message: Message, sender: ActorRef) {
    let Some(recipient) = self.self_ref.upgrade() else {
      return;
    };
    self.dead_letters.tell(DeadLetter::from_message(message, sender.clone(), recipient), sender);
  }
}

/// The pending messages of the test actor and whether some thread is already
/// handling one.
///
/// `offer` decides "is somebody handling messages?" and appends to the pending
/// list in one lock, and `next_or_release` takes the next message or lowers the
/// flag in one lock. A message therefore cannot slip in between the decision to
/// stop handling and the decision to keep going: either the offering thread
/// raises the flag and handles the message itself, or the handling thread sees
/// it in the list before it lowers the flag.
struct Mailbox {
  state: Mutex<MailboxState>,
  pilot: Mutex<Option<Box<dyn AutoPilot>>>,
}

impl Mailbox {
  fn new() -> Self {
    Self { state: Mutex::new(MailboxState { pending: VecDeque::new(), handling: false }), pilot: Mutex::new(None) }
  }

  /// Appends an envelope and claims the right to handle it when no other thread is
  /// handling one. Returns whether the caller has to handle the messages.
  fn offer(&self, envelope: Envelope) -> bool {
    let mut state = self.lock();
    state.pending.push_back(envelope);
    if state.handling {
      return false;
    }
    state.handling = true;
    true
  }

  /// Takes the oldest pending message, or lowers the handling flag when the list
  /// is empty.
  fn next_or_release(&self) -> Option<Envelope> {
    let mut state = self.lock();
    match state.pending.pop_front() {
      | Some(next) => Some(next),
      | None => {
        state.handling = false;
        None
      },
    }
  }

  /// Takes the installed pilot, so it can run outside the mailbox lock.
  fn take_pilot(&self) -> Option<Box<dyn AutoPilot>> {
    self.lock_pilot().take()
  }

  /// Puts `pilot` back unless another thread already installed one.
  fn restore_pilot(&self, pilot: Option<Box<dyn AutoPilot>>) {
    let mut slot = self.lock_pilot();
    if slot.is_none() {
      *slot = pilot;
    }
  }

  fn lock_pilot(&self) -> MutexGuard<'_, Option<Box<dyn AutoPilot>>> {
    self.pilot.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn lock(&self) -> MutexGuard<'_, MailboxState> {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }
}

struct MailboxState {
  pending: VecDeque<Envelope>,
  handling: bool,
}

/// Lowers the handling flag of its mailbox if the handling thread unwinds, so a
/// panicking pilot does not stop the test actor for good.
///
/// `finish` must be called on the normal path; it makes the `Drop` a no-op, so
/// the flag that `next_or_release` already lowered is not lowered a second time
/// behind another thread's back.
struct MailboxGuard<'a> {
  mailbox: Option<&'a Mailbox>,
}

impl<'a> MailboxGuard<'a> {
  fn new(mailbox: &'a Mailbox) -> Self {
    Self { mailbox: Some(mailbox) }
  }

  fn finish(mut self) {
    self.mailbox = None;
  }
}

impl Drop for MailboxGuard<'_> {
  fn drop(&mut self) {
    if let Some(mailbox) = self.mailbox {
      mailbox.lock().handling = false;
    }
  }
}
