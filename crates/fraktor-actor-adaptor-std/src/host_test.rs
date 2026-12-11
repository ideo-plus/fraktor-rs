//! Unit tests for the wait clock and the wait signal of the standard
//! library's execution host.

use crate::tests::dilated;
use core::time::Duration;

use fraktor_actor_port::ExecutionHost;

use super::StdExecutionHost;

use std::thread;
#[test]
fn the_wait_clock_runs_forward_in_real_time() {
  let before = StdExecutionHost.wait_time().expect("the std host has a wait clock");
  thread::sleep(dilated(Duration::from_millis(5)));
  let after = StdExecutionHost.wait_time().expect("the std host has a wait clock");

  assert!(after >= before + Duration::from_millis(5), "{before:?} then {after:?}");
}

#[test]
fn a_wait_signal_keeps_a_raise_that_comes_before_the_wait() {
  let signal = StdExecutionHost.new_wait_signal().expect("the std host has a wait signal");

  signal.notify();

  assert!(signal.wait(dilated(Duration::from_secs(5))), "the earlier raise ends the wait at once");
  assert!(!signal.wait(dilated(Duration::from_millis(1))), "the wait lowered the signal");
}

#[test]
fn each_wait_gets_a_signal_of_its_own() {
  let first = StdExecutionHost.new_wait_signal().expect("the std host has a wait signal");
  let second = StdExecutionHost.new_wait_signal().expect("the std host has a wait signal");

  first.notify();

  assert!(!second.wait(dilated(Duration::from_millis(1))), "a raise of one wait's signal does not wake another");
  assert!(first.wait(dilated(Duration::from_millis(1))));
}
