//! Unit tests for the ask protocol's reply slot: what it releases, which
//! lock a piped recipient may take, the deadline a pipe arms, and the wakers a
//! wait leaves.

use core::time::Duration;
use std::boxed::Box;
use std::cell::RefCell;
use std::sync::Mutex;
use std::vec::Vec;

use super::{AskDeadline, AskFailure, AskTimer, TimerCancel, TimerDecision};
use crate::kernel::actor::Status;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::timeout::Timeout;

/// A timer for tests whose asks schedule no watcher deadline.
const NO_DEADLINES: AskTimer = AskTimer { schedule_after: no_deadline };

fn no_deadline(_delay: Duration, _decide: TimerDecision) -> TimerCancel {
  panic!("these tests schedule no watcher deadline")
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
  responder.start_ask_with("responder", deadline, NO_DEADLINES, |replier| responder.tell("question", replier))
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

/// A decision [`HELD`] scheduled, and whether it was stopped.
struct HeldDecision {
  decide: Option<TimerDecision>,
  stopped: bool,
}

std::thread_local! {
  /// The decisions [`HELD`] scheduled on this thread.
  static HELD_DECISIONS: RefCell<Vec<HeldDecision>> = const { RefCell::new(Vec::new()) };
}

/// A timer for tests that keeps each decision until the test runs it with
/// [`run_held_decisions`]. Like the standard library's deadline timer, it
/// keeps a stopped decision, which then never runs.
const HELD: AskTimer = AskTimer { schedule_after: hold_decision };

fn hold_decision(_delay: Duration, decide: TimerDecision) -> TimerCancel {
  let index = HELD_DECISIONS.with(|held| {
    let mut held = held.borrow_mut();
    held.push(HeldDecision { decide: Some(decide), stopped: false });
    held.len() - 1
  });
  Box::new(move || HELD_DECISIONS.with(|held| held.borrow_mut()[index].stopped = true))
}

/// Runs the decisions held on this thread that were not stopped, and the
/// deliveries they hand back.
fn run_held_decisions() {
  let decisions: Vec<TimerDecision> = HELD_DECISIONS.with(|held| {
    held.borrow_mut().iter_mut().filter(|held| !held.stopped).filter_map(|held| held.decide.take()).collect()
  });
  for decide in decisions {
    if let Some(delivery) = decide() {
      delivery();
    }
  }
}

/// The decisions held on this thread that may still run.
fn held_decisions() -> usize {
  HELD_DECISIONS.with(|held| held.borrow().iter().filter(|held| !held.stopped && held.decide.is_some()).count())
}

/// The deadline of the asks whose pipe must arm it: long enough that the
/// pipe comes before it on a slow runner, so it is armed rather than sent at
/// once.
const ARMED: Duration = Duration::from_millis(500);

fn ask_held(responder: &ActorRef, timeout: Duration) -> super::AskHandle {
  let deadline = AskDeadline::from_timeout(Timeout::new(timeout), responder, "&str");
  responder.start_ask_with("responder", deadline, HELD, |replier| responder.tell("question", replier))
}

/// The messages a [`recorder`] got, each with whether the reply slot was free
/// when it arrived.
type Received = Arc<Mutex<Vec<(Message, bool)>>>;

/// A recipient that records each message, and whether the reply slot `slot`
/// was free when it arrived.
fn recorder(system: &mut ActorSystem, slot: &Arc<super::AskSlot>) -> (ActorRef, Received) {
  let slot = Arc::downgrade(slot);
  let received = Arc::new(Mutex::new(Vec::new()));
  let recorded = received.clone();
  let recipient = system.function_ref("recipient", move |_sender: &ActorRef, message: Message| {
    let free = slot.upgrade().is_none_or(|slot| slot.try_lock().is_some());
    recorded.lock().unwrap().push((message, free));
  });
  (recipient, received)
}

fn is_timed_out_failure(message: &Message) -> bool {
  message
    .downcast_ref::<Status>()
    .and_then(Status::cause)
    .is_some_and(|cause| cause.downcast_ref::<crate::kernel::routing::AskTimeoutException>().is_some())
}

#[test]
fn ask_timeout_sends_the_piped_failure_outside_the_reply_slot_lock() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: &ActorRef, _: Message| {});
  let future = ask_held(&responder, Duration::from_millis(20));
  let (recipient, received) = recorder(&mut system, &future.slot);
  future.pipe_to(recipient);

  assert!(matches!(future.try_await_result(Duration::from_secs(1)), Err(AskFailure::AskTimedOut(_))));
  let received = received.lock().unwrap();
  assert_eq!(received.len(), 1, "the expiry is piped once");
  assert!(is_timed_out_failure(&received[0].0), "the expiry is piped as Status::failure");
  assert!(received[0].1, "the piped recipient must be able to reenter the ask");
}

#[test]
fn a_pipe_arms_the_deadline_that_fails_its_recipient() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: &ActorRef, _: Message| {});
  let future = ask_held(&responder, ARMED);
  let (recipient, received) = recorder(&mut system, &future.slot);
  future.pipe_to(recipient);
  assert_eq!(held_decisions(), 1, "the pipe arms the ask's deadline");

  std::thread::sleep(ARMED + Duration::from_millis(100));
  run_held_decisions();

  let received = received.lock().unwrap();
  assert_eq!(received.len(), 1, "the deadline pipes the expiry once");
  assert!(is_timed_out_failure(&received[0].0), "the expiry is piped as Status::failure");
  assert!(received[0].1, "the deadline sends outside the reply slot lock");
}

#[test]
fn the_deadline_of_a_dropped_piped_ask_holds_its_slot_until_it_runs() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: &ActorRef, _: Message| {});
  let future = ask_held(&responder, ARMED);
  let weak_slot = Arc::downgrade(&future.slot);
  let (recipient, received) = recorder(&mut system, &future.slot);
  future.pipe_to(recipient);
  drop(future);
  assert!(weak_slot.upgrade().is_some(), "the armed deadline keeps the slot of the dropped ask");

  std::thread::sleep(ARMED + Duration::from_millis(100));
  run_held_decisions();

  assert_eq!(received.lock().unwrap().len(), 1, "the dropped ask still fails its piped recipient");
  assert!(weak_slot.upgrade().is_none(), "the deadline released the slot once it ran");
}

#[test]
fn a_reply_stops_the_deadline_and_releases_the_slot() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: &ActorRef, _message: Message| captured.set(sender));
  let future = ask_held(&responder, Duration::from_secs(60));
  let weak_slot = Arc::downgrade(&future.slot);
  let (recipient, received) = recorder(&mut system, &future.slot);
  future.pipe_to(recipient);
  let replier = ask_sender.take();
  replier.tell("reply", responder.clone());
  assert_eq!(held_decisions(), 0, "the reply stopped the deadline");

  drop(future);
  drop(replier);
  assert!(
    weak_slot.upgrade().is_none(),
    "nothing holds the slot of the replied ask, though the timer keeps the stopped decision"
  );
  let received = received.lock().unwrap();
  assert_eq!(received.len(), 1, "only the reply is piped");
  assert_eq!(received[0].0.downcast_ref::<&str>(), Some(&"reply"));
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

#[test]
fn a_panicking_piped_recipient_does_not_stop_the_next_expiry_or_the_wait() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: &ActorRef, _: Message| {});
  let future = ask_held(&responder, ARMED);
  let panicking = system.function_ref("panicking", |_: &ActorRef, _: Message| panic!("piped recipient failure"));
  let (recipient, received) = recorder(&mut system, &future.slot);
  future.pipe_to(panicking);
  future.pipe_to(recipient);
  assert_eq!(held_decisions(), 1, "both recipients are piped before the deadline");
  std::thread::sleep(ARMED + Duration::from_millis(100));

  let result =
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| future.try_await_result(Duration::from_secs(1))));

  assert!(matches!(result, Ok(Err(AskFailure::AskTimedOut(_)))), "the wait gets the expiry, not the panic");
  assert_eq!(received.lock().unwrap().len(), 1, "the panic did not stop the next recipient's expiry");
}
