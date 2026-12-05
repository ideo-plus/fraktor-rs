//! Unit tests for the factory of condvar wake signals.

use std::time::Duration;

use fraktor_actor_port::WakeSignalFactory;

use super::CondvarSignalFactory;

#[test]
fn each_signal_is_its_own() {
  let first = CondvarSignalFactory.new_signal();
  let second = CondvarSignalFactory.new_signal();

  first.notify();

  assert!(!second.wait(Duration::from_millis(1)), "a notify of one signal raised another");
  assert!(first.wait(Duration::from_millis(1)));
}
