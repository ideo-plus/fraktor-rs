//! Unit tests for [`AskFuture`](super::AskFuture).

use core::time::Duration;
use std::sync::mpsc;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Instant;

use crate::adaptor::attach_wait_driver;
use crate::adaptor::AskError;
use crate::adaptor::ChannelBoundary;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::message::Message;
use crate::kernel::timeout::Timeout;

use super::AskFuture;

mod ask_reply_mbt_test;

/// An actor that ignores every message, so an `ask` it receives never replies.
struct SilentActor;

impl Actor for SilentActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

/// Collects what a function reference receives, so a test can read it back.
#[derive(Clone, Default)]
struct Sink {
  received: Arc<Mutex<Vec<Message>>>,
}

impl Sink {
  fn record(&self, message: Message) {
    self.received.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push(message);
  }

  fn take(&self) -> Vec<Message> {
    core::mem::take(&mut self.received.lock().unwrap_or_else(|poisoned| poisoned.into_inner()))
  }
}

/// Shares the sender an `ask` used, so a test can reply to it.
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
      .clone()
      .expect("the responder should have captured the ask sender")
  }
}

fn system() -> ActorSystem {
  ActorSystem::new("AskFutureSpec", Arc::new(ChannelBoundary::new()))
}

#[test]
fn dropping_unanswered_watched_ask_releases_the_reply_slot() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: &ActorRef, _message: Message| captured.set(sender));
  let watcher = system.function_ref("watcher", |_: &ActorRef, _: Message| {});

  let future = responder.ask("question");
  let weak_slot = Arc::downgrade(&future.slot);
  let replier = ask_sender.sender.lock().unwrap().take().expect("captured ask replier");
  drop(replier.send_system_message(SystemMessage::Watch { watchee: replier.clone(), watcher }));

  drop(future);
  drop(replier);
  assert!(weak_slot.upgrade().is_none(), "the watched ask kept its reply slot alive");
}

#[test]
fn ask_timeout_drops_pending_recipient_outside_the_reply_slot_lock() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: &ActorRef, _: Message| {});
  let future = responder.ask_with_timeout("question", Timeout::new(Duration::from_millis(100)));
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

  assert!(matches!(future.try_await_result(Duration::from_secs(1)), Err(AskError::AskTimedOut)));
  assert_eq!(*result.lock().unwrap(), Some(true), "recipient drop must be able to reenter the ask");
}

#[test]
fn a_panicking_ask_watcher_does_not_stop_other_notices_or_the_reply_pipe() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: &ActorRef, _: Message| captured.set(sender));
  let panicking = system.function_ref("panicking", |_: &ActorRef, _: Message| panic!("watcher failure"));
  let notices = Sink::default();
  let notice_sink = notices.clone();
  let watcher = system.function_ref("watcher", move |_: &ActorRef, message: Message| notice_sink.record(message));
  let replies = Sink::default();
  let reply_sink = replies.clone();
  let recipient = system.function_ref("recipient", move |_: &ActorRef, message: Message| reply_sink.record(message));
  let future = responder.ask("question");
  future.pipe_to(recipient);
  let replier = ask_sender.take();
  for watcher in [panicking, watcher] {
    drop(replier.send_system_message(SystemMessage::Watch { watchee: replier.clone(), watcher }));
  }

  let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| replier.tell("answer", responder)));

  let replies = replies.take();
  assert_eq!(replies.len(), 1, "watcher panic suppressed the reply pipe");
  assert_eq!(replies[0], "answer");
  assert_eq!(notices.take().len(), 1, "watcher panic suppressed the next watcher");
  assert!(result.is_ok(), "watcher panic must stay in its own delivery");
}

#[test]
fn a_blocked_ask_watcher_does_not_delay_another_ask_deadline() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: &ActorRef, _: Message| captured.set(sender));
  let (entered, blocked) = mpsc::channel();
  let (release, released) = mpsc::channel::<()>();
  let released = Mutex::new(released);
  let blocker = system.function_ref("blocker", move |_: &ActorRef, _: Message| {
    entered.send(()).unwrap();
    released.lock().unwrap().recv_timeout(Duration::from_secs(4)).expect("the test releases the blocked watcher");
  });
  let quiet = system.function_ref("quiet", |_: &ActorRef, _: Message| {});
  let timeout = Timeout::new(Duration::from_millis(100));
  let _first = responder.ask_with_timeout("first", timeout);
  let first = ask_sender.take();
  drop(first.send_system_message(SystemMessage::Watch { watchee: first.clone(), watcher: blocker }));
  blocked.recv_timeout(Duration::from_secs(2)).expect("the first watcher received its notice");

  let second = responder.ask_with_timeout("second", timeout);
  let second_replier = ask_sender.take();
  drop(second_replier.send_system_message(SystemMessage::Watch { watchee: second_replier.clone(), watcher: quiet }));
  let waited = Instant::now();
  while second.slot.lock().outcome.is_none() && waited.elapsed() < Duration::from_millis(700) {
    std::thread::sleep(Duration::from_millis(2));
  }
  let expired = matches!(second.slot.lock().outcome, Some(super::AskOutcome::TimedOut));
  release.send(()).expect("release the first watcher");

  assert!(expired, "a blocked watcher prevented another deadline from expiring");
}

#[test]
fn pipe_to_before_the_reply_sends_the_reply_once_it_arrives() {
  let mut system = system();

  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: &ActorRef, _message: Message| captured.set(sender));

  let sink = Sink::default();
  let recorder = sink.clone();
  let recipient =
    system.function_ref("recipient", move |_sender: &ActorRef, message: Message| recorder.record(message));

  let future: AskFuture = responder.ask("question");

  future.pipe_to(recipient);

  let sender = ask_sender.take();
  sender.tell("answer", sender.clone());

  let received = sink.take();
  assert_eq!(received.len(), 1, "the reply should be piped exactly once");
  assert_eq!(received[0], "answer");
}

#[test]
fn pipe_to_after_the_reply_sends_the_reply_at_once() {
  let mut system = system();

  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: &ActorRef, _message: Message| captured.set(sender));

  let sink = Sink::default();
  let recorder = sink.clone();
  let recipient =
    system.function_ref("recipient", move |_sender: &ActorRef, message: Message| recorder.record(message));

  let future = responder.ask("question");
  let sender = ask_sender.take();
  sender.tell("answer", sender.clone());
  assert!(future.is_completed(), "the reply should have arrived before pipe_to");

  future.pipe_to(recipient);

  let received = sink.take();
  assert_eq!(received.len(), 1, "the reply should be piped exactly once");
  assert_eq!(received[0], "answer");
}

#[test]
fn a_reply_to_the_piped_sender_is_dropped_and_the_result_is_unchanged() {
  let mut system = system();

  let responder_sink = Sink::default();
  let responder_recorder = responder_sink.clone();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: &ActorRef, message: Message| {
    responder_recorder.record(message);
    captured.set(sender);
  });

  let recipient = system.function_ref("recipient", move |sender: &ActorRef, _message: Message| {
    sender.tell("reply-to-pipe", sender.clone());
  });

  let future = responder.ask("question");
  let sender = ask_sender.take();
  sender.tell("answer", sender.clone());

  future.pipe_to(recipient);

  assert_eq!(
    responder_sink.take().len(),
    1,
    "the responder should receive only the original question, never the piped reply"
  );
  assert_eq!(future.await_result(core::time::Duration::from_secs(1)), "answer");
}

#[test]
fn an_unanswered_ask_on_a_registered_driver_times_out_within_max() {
  let mut system = system();
  // A driver is registered for this shard, so the wait drives the shard
  // instead of only blocking on the condition variable.
  crate::adaptor::attach_wait_driver(&system);
  let silent = system.actor_of(Props::new(|| SilentActor));

  let max = core::time::Duration::from_millis(300);
  let started = std::time::Instant::now();
  let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| silent.ask("question").await_result(max)));
  let elapsed = started.elapsed();

  assert!(outcome.is_err(), "an unanswered ask should panic with the timeout");
  // `drive_until` spends up to `max` driving the shard; the fallback wait must
  // reuse that budget, so the total stays close to `max`, not `2 * max`.
  assert!(elapsed < max + core::time::Duration::from_millis(250), "waited {elapsed:?}, more than about one {max:?}");
}

struct DelayedReply;

impl Actor for DelayedReply {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    std::thread::sleep(Duration::from_millis(150));
    context.sender().tell(message, context.self_ref());
  }
}

fn check_delayed_reply(timeout: Duration) {
  let mut system = system();
  attach_wait_driver(&system);
  let actor = system.actor_of(Props::new(|| DelayedReply));
  let ask = actor.ask_with_timeout("question", Timeout::new(timeout));

  let first = ask.try_await_result(Duration::from_millis(100));
  assert!(matches!(first, Err(AskError::WaitTimedOut)), "{first:?}");
  assert!(ask.is_completed(), "the actor should have replied during the first wait");
  assert_eq!(ask.try_await_result(Duration::ZERO).expect("the reply arrived within the ask deadline"), "question");
}

#[test]
fn a_reply_after_the_wait_limit_is_available_to_a_later_wait() {
  check_delayed_reply(Duration::from_secs(2));
}

#[test]
fn an_explicit_ask_deadline_is_used_instead_of_a_fixed_timeout() {
  let mut system = system();
  attach_wait_driver(&system);
  let actor = system.actor_of(Props::new(|| SilentActor));
  let timeout = Duration::from_millis(40);
  let started = Instant::now();
  let ask = actor.ask_with_timeout("question", Timeout::new(timeout));

  let outcome = ask.try_await_result(Duration::from_millis(150));
  assert!(matches!(outcome, Err(AskError::AskTimedOut)), "{outcome:?}");
  assert!(started.elapsed() >= timeout);
}

#[test]
fn a_timeout_beyond_the_clock_range_still_sends_the_question() {
  check_delayed_reply(Duration::MAX);
}

// The acceptance conditions of #948 (#931 S8): the notice that a watcher of an
// ask's temporary reply handle gets at the ask's deadline. Pekko schedules the
// deadline on a scheduler that runs on its own thread in real time
// (`AskSupport.scala:725-742`) and sends the watchers a `DeathWatchNotification`
// when the promise ends (`:663`). These tests hold that behavior whatever runs
// the deadline.

/// A boundary whose clock may not be read, as `ClocklessBoundary` in
/// `tests/restart_limit_zero_no_clock.rs`.
struct ClocklessBoundary {
  transport: ChannelBoundary,
}

impl crate::kernel::executor::ShardBoundary for ClocklessBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    panic!("an ask's deadline must not read the boundary's clock");
  }

  fn post(&self, envelope: crate::kernel::message::Envelope) {
    crate::kernel::executor::ShardBoundary::post(&self.transport, envelope);
  }

  fn poll(&self) -> Option<crate::kernel::message::Envelope> {
    crate::kernel::executor::ShardBoundary::poll(&self.transport)
  }

  fn poll_within(&self, max: Duration) -> Option<crate::kernel::message::Envelope> {
    crate::kernel::executor::ShardBoundary::poll_within(&self.transport, max)
  }

  fn has_pending(&self) -> bool {
    crate::kernel::executor::ShardBoundary::has_pending(&self.transport)
  }

  fn close(&self) {
    crate::kernel::executor::ShardBoundary::close(&self.transport);
  }
}

/// Starts an ask with `timeout` on `system` and has a function reference watch
/// its temporary reply handle. Returns the future, the reply handle, the
/// watcher's notices and the instant the ask started.
fn watched_ask(system: &mut ActorSystem, timeout: Timeout) -> (AskFuture, ActorRef, ActorRef, Sink, Instant) {
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: &ActorRef, _: Message| captured.set(sender));
  let notices = Sink::default();
  let sink = notices.clone();
  let watcher = system.function_ref("watcher", move |_: &ActorRef, message: Message| sink.record(message));
  let started = Instant::now();
  let future = responder.ask_with_timeout("question", timeout);
  let replier = ask_sender.take();
  drop(replier.send_system_message(SystemMessage::Watch { watchee: replier.clone(), watcher }));
  (future, replier, responder, notices, started)
}

/// Waits at most `max` for `notices` to hold at least `count` messages, and
/// returns how many it holds then.
fn wait_for_notices(notices: &Sink, count: usize, max: Duration) -> usize {
  let deadline = Instant::now() + max;
  loop {
    let held = notices.received.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).len();
    if held >= count || Instant::now() >= deadline {
      return held;
    }
    std::thread::sleep(Duration::from_millis(2));
  }
}

#[test]
fn a_watcher_gets_its_notice_at_the_deadline_without_a_drive() {
  let mut system = system();
  let (_future, _replier, _responder, notices, started) =
    watched_ask(&mut system, Timeout::new(Duration::from_millis(50)));

  assert_eq!(wait_for_notices(&notices, 1, Duration::from_secs(2)), 1, "the notice came without a drive");
  assert!(started.elapsed() >= Duration::from_millis(50), "the notice came before the deadline");
  std::thread::sleep(Duration::from_millis(100));
  assert_eq!(notices.take().len(), 1, "the notice came once");
}

#[test]
fn a_clockless_system_gets_the_notice_in_real_time_without_reading_its_clock() {
  let mut system =
    ActorSystem::new("AskFutureClockless", Arc::new(ClocklessBoundary { transport: ChannelBoundary::new() }));
  let (_future, _replier, _responder, notices, _started) =
    watched_ask(&mut system, Timeout::new(Duration::from_millis(50)));

  assert_eq!(wait_for_notices(&notices, 1, Duration::from_secs(2)), 1, "the notice came in real time");
}

#[test]
fn a_reply_racing_the_deadline_gives_the_watcher_one_notice() {
  for _ in 0..5 {
    let mut system = system();
    let (future, replier, responder, notices, _started) =
      watched_ask(&mut system, Timeout::new(Duration::from_millis(20)));
    let racer = std::thread::spawn(move || {
      std::thread::sleep(Duration::from_millis(20));
      replier.tell("answer", responder);
    });
    racer.join().expect("the reply thread ends");

    assert_eq!(wait_for_notices(&notices, 1, Duration::from_secs(2)), 1);
    std::thread::sleep(Duration::from_millis(60));
    assert_eq!(notices.take().len(), 1, "the reply and the deadline gave one notice together");
    assert!(matches!(future.try_await_result(Duration::ZERO), Ok(_) | Err(AskError::AskTimedOut)));
  }
}

#[test]
fn a_reply_before_a_long_deadline_gives_one_notice_and_cancels_the_deadline() {
  let mut system = system();
  let (future, replier, responder, notices, _started) =
    watched_ask(&mut system, Timeout::new(Duration::from_millis(300)));
  replier.tell("answer", responder);

  assert_eq!(wait_for_notices(&notices, 1, Duration::from_secs(1)), 1, "the reply ended the ask");
  std::thread::sleep(Duration::from_millis(500));
  assert_eq!(notices.take().len(), 1, "the cancelled deadline gave no second notice");
  assert_eq!(future.try_await_result(Duration::ZERO).expect("the reply"), "answer");
}

#[test]
fn a_deadline_beyond_the_clock_s_range_gives_no_notice_until_the_reply() {
  let mut system = system();
  let (_future, replier, responder, notices, _started) = watched_ask(&mut system, Timeout::new(Duration::MAX));

  std::thread::sleep(Duration::from_millis(100));
  assert!(notices.take().is_empty(), "a deadline beyond the clock's range never comes");
  replier.tell("answer", responder);
  assert_eq!(wait_for_notices(&notices, 1, Duration::from_secs(1)), 1, "the reply ended the ask");
}

#[test]
fn a_wait_that_does_not_drive_wakes_soon_after_a_reply_from_another_thread() {
  let mut system = system();
  let ask_sender = AskSender::default();
  let captured = ask_sender.clone();
  let responder = system.function_ref("responder", move |sender: &ActorRef, _: Message| captured.set(sender));
  let future = responder.ask("question");
  let replier = ask_sender.take();
  let reply = std::thread::spawn(move || {
    std::thread::sleep(Duration::from_millis(50));
    replier.tell("answer", responder);
  });

  let waited = Instant::now();
  let answer = future.try_await_result(Duration::from_secs(5)).expect("the reply arrives");
  let elapsed = waited.elapsed();
  reply.join().expect("the reply thread ends");

  assert_eq!(answer, "answer");
  assert!(elapsed < Duration::from_millis(500), "the reply woke the wait at once, not after a sleep slice: {elapsed:?}");
}

#[test]
fn waits_that_end_leave_no_wakers_behind() {
  let mut system = system();
  let responder = system.function_ref("responder", |_: &ActorRef, _: Message| {});
  let future = responder.ask("question");

  for _ in 0..100 {
    assert!(matches!(future.try_await_result(Duration::ZERO), Err(AskError::WaitTimedOut)));
  }
  assert!(matches!(future.try_await_result(Duration::from_millis(5)), Err(AskError::WaitTimedOut)));

  assert!(future.slot.lock().wakers.is_empty(), "every wait removed its waker when it ended");
}
