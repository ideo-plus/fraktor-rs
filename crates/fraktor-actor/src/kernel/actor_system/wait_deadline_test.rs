//! Unit tests for the limit of a blocking wait.

use core::cell::Cell;
use core::time::Duration;

use super::WaitDeadline;

#[test]
fn a_limit_is_the_wait_clock_reading_plus_the_wait() {
  assert_eq!(
    WaitDeadline::from_reading(Some(Duration::from_secs(5)), Duration::from_secs(2)),
    WaitDeadline::At(Duration::from_secs(7))
  );
}

#[test]
fn a_limit_passes_when_the_wait_clock_reaches_it() {
  let deadline = WaitDeadline::At(Duration::from_secs(7));

  assert!(!deadline.passed_at(Some(Duration::from_millis(6_999))));
  assert!(deadline.passed_at(Some(Duration::from_secs(7))));
}

#[test]
fn a_limit_beyond_the_clock_s_range_never_passes() {
  let deadline = WaitDeadline::from_reading(Some(Duration::MAX), Duration::from_nanos(1));

  assert_eq!(deadline, WaitDeadline::Unbounded);
  assert!(!deadline.passed_at(Some(Duration::MAX)));
}

#[test]
fn a_host_without_a_wait_clock_counts_the_limit_as_passed() {
  let deadline = WaitDeadline::from_reading(None, Duration::from_secs(60));

  assert_eq!(deadline, WaitDeadline::NoClock);
  assert!(deadline.passed_at(None));
  assert!(!deadline.drive(|| panic!("a wait that cannot measure its limit does not step"), || false));
}

#[test]
fn a_drive_steps_until_the_wait_completes() {
  let steps = Cell::new(0);

  let completed = WaitDeadline::after(Duration::from_secs(5)).drive(
    || {
      steps.set(steps.get() + 1);
      true
    },
    || steps.get() == 3,
  );

  assert!(completed);
  assert_eq!(steps.get(), 3);
}

#[test]
fn a_drive_that_finds_no_work_ends_when_the_limit_passes() {
  let completed = WaitDeadline::after(Duration::from_millis(10)).drive(|| false, || false);

  assert!(!completed);
}
