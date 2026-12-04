//! Unit tests for the real-time timer of an ask's deadline.

use core::time::Duration;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};

use fraktor_actor_port::{DeadlineJob, DeadlineTimer};

use super::schedule_cancellable;
use crate::StdExecutionHost;

#[test]
fn a_cancel_before_the_deadline_stops_the_job() {
  let runs = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&runs);
  let cancel = schedule_cancellable(
    Duration::from_millis(50),
    Box::new(move || {
      counted.fetch_add(1, Ordering::SeqCst);
      None
    }),
  );

  assert!(cancel.cancel(), "the job had not run");
  std::thread::sleep(Duration::from_millis(150));
  assert_eq!(runs.load(Ordering::SeqCst), 0);
}

#[test]
fn a_job_that_ran_cannot_be_cancelled_afterwards() {
  let (ran, done) = mpsc::channel();
  let cancel = schedule_cancellable(
    Duration::ZERO,
    Box::new(move || {
      ran.send(()).expect("the test waits for the job");
      None
    }),
  );

  done.recv_timeout(Duration::from_secs(2)).expect("the job ran");
  assert!(!cancel.cancel(), "a cancel after the job ran does not report success");
}

#[test]
fn a_delivery_runs_off_the_timer_thread_and_a_blocked_one_does_not_delay_the_next_deadline() {
  let (seen, threads) = mpsc::channel::<(&'static str, Option<String>)>();
  let (release, blocked) = mpsc::channel::<()>();
  let blocking = seen.clone();
  let _first = StdExecutionHost.schedule_after(
    Duration::ZERO,
    Box::new(move || {
      blocking.send(("decide", std::thread::current().name().map(String::from))).expect("the test listens");
      Some(Box::new(move || {
        blocking.send(("deliver", std::thread::current().name().map(String::from))).expect("the test listens");
        let _released = blocked.recv_timeout(Duration::from_secs(5));
      }) as DeadlineJob)
    }),
  );
  let (decide, timer_thread) = threads.recv_timeout(Duration::from_secs(2)).expect("the decision ran");
  let (deliver, delivery_thread) = threads.recv_timeout(Duration::from_secs(2)).expect("the delivery ran");
  assert_eq!((decide, deliver), ("decide", "deliver"));
  assert_ne!(timer_thread, delivery_thread, "the delivery runs outside the timer's context");

  let second = seen;
  let _next = StdExecutionHost.schedule_after(
    Duration::from_millis(10),
    Box::new(move || {
      second.send(("next", None)).expect("the test listens");
      None
    }),
  );
  let (next, _) = threads.recv_timeout(Duration::from_secs(2)).expect("the next deadline came while a delivery blocks");
  assert_eq!(next, "next");
  release.send(()).expect("the blocked delivery waits");
}
