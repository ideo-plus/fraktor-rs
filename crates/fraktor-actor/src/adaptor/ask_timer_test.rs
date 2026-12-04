//! Unit tests for the real-time timer of an ask's deadline.

use core::time::Duration;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};

use super::schedule;

#[test]
fn a_cancel_before_the_deadline_stops_the_job() {
  let runs = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&runs);
  let cancel = schedule(
    Duration::from_millis(50),
    Box::new(move || {
      counted.fetch_add(1, Ordering::SeqCst);
    }),
  );

  assert!(cancel.cancel(), "the job had not run");
  assert!(cancel.is_cancelled());
  std::thread::sleep(Duration::from_millis(150));
  assert_eq!(runs.load(Ordering::SeqCst), 0);
}

#[test]
fn a_job_that_ran_cannot_be_cancelled_afterwards() {
  let (ran, done) = mpsc::channel();
  let cancel = schedule(Duration::ZERO, Box::new(move || ran.send(()).expect("the test waits for the job")));

  done.recv_timeout(Duration::from_secs(2)).expect("the job ran");
  assert!(!cancel.cancel(), "a cancel after the job ran does not report success");
  assert!(!cancel.is_cancelled(), "a job that ran is not cancelled");
}
