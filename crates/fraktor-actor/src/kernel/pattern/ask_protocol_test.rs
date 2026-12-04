//! Unit tests for the ask protocol's reply slot: what it releases, which
//! lock a dropped recipient may take, and the wakers a wait leaves.

use core::time::Duration;
use std::sync::Mutex;

use super::{AskDeadline, AskFailure, AskTimer, TimerCancel, TimerJob};
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::timeout::Timeout;

/// A timer for tests whose asks schedule no watcher deadline.
const NO_DEADLINES: AskTimer = AskTimer { schedule_after: no_deadline, run_detached: run_here };

fn no_deadline(_delay: Duration, _job: TimerJob) -> Option<TimerCancel> {
  panic!("these tests schedule no watcher deadline")
}

fn run_here(job: TimerJob) -> Result<(), TimerJob> {
  Err(job)
}

fn system() -> ActorSystem {
  ActorSystem::new("AskProtocolSpec", Arc::new(ChannelBoundary::new()))
}

/// Shares the sender an ask used, so a test can reply to it.
#[derive(Clone, Default)]
struct AskSender {
  sender: Arc<Mutex<Option<ActorRef>>>,
}

impl AskSender {
  fn set(&self, sender: &ActorRef) {
    *self.sender.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(sender.clone());
  }

  fn take(&self) -> ActorRef {
    self
      .sender
      .lock()
      .unwrap_or_else(|poisoned| poisoned.into_inner())
      .take()
      .expect("the responder captured the sender")
  }
}

fn ask(responder: &ActorRef, deadline: AskDeadline) -> super::AskHandle {
  responder.start_ask_with(deadline, NO_DEADLINES, |replier| responder.tell("question", replier))
}

#[test]
fn dropping_unanswered_watched_ask_releases_the_reply_slot() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: &ActorRef, _message: Message| captured.set(sender));
  let watcher = system.function_ref("watcher", |_: &ActorRef, _: Message| {});

  let future = ask(&responder, AskDeadline::Unspecified);
  let weak_slot = Arc::downgrade(&future.slot);
  let replier = ask_sender.take();
  drop(replier.send_system_message(SystemMessage::Watch { watchee: replier.clone(), watcher }));

  drop(future);
  drop(replier);
  assert!(weak_slot.upgrade().is_none(), "the watched ask kept its reply slot alive");
}

#[test]
fn ask_timeout_drops_pending_recipient_outside_the_reply_slot_lock() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: &ActorRef, _: Message| {});
  let future = ask(&responder, AskDeadline::from_timeout(Timeout::new(Duration::from_millis(100))));
  let slot = Arc::downgrade(&future.slot);
  let result = Arc::new(Mutex::new(None));
  let recorded = result.clone();

  struct OnDrop<F: Fn()>(F);
  impl<F: Fn()> Drop for OnDrop<F> {
    fn drop(&mut self) {
      self.0();
    }
  }

  let detector = OnDrop(move || {
    let slot = slot.upgrade().expect("the future still owns the slot");
    *recorded.lock().unwrap() = Some(slot.try_lock().is_some());
  });
  let recipient = responder.replier("pending", move |_sender: &ActorRef, _message: Message| {
    std::hint::black_box(&detector);
  });
  future.pipe_to(recipient);

  assert!(matches!(future.try_await_result(Duration::from_secs(1)), Err(AskFailure::AskTimedOut)));
  assert_eq!(*result.lock().unwrap(), Some(true), "recipient drop must be able to reenter the ask");
}

#[test]
fn waits_that_end_leave_no_wakers_behind() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: &ActorRef, _: Message| {});
  let future = ask(&responder, AskDeadline::Unspecified);

  for _ in 0..100 {
    assert!(matches!(future.try_await_result(Duration::ZERO), Err(AskFailure::WaitTimedOut)));
  }
  assert!(matches!(future.try_await_result(Duration::from_millis(5)), Err(AskFailure::WaitTimedOut)));

  assert!(future.slot.lock().wakers.is_empty(), "every wait removed its waker when it ended");
}
