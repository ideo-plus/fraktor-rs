//! Unit tests for the blocking wait on a termination future.

use alloc::string::ToString;
use core::time::Duration;
use std::sync::Arc;

use crate::kernel::actor_system::ActorSystem;
use crate::kernel::setup::ActorSystemSetup;
use crate::kernel::tests::ChannelBoundary;

use super::TerminationWaitError;

#[test]
fn wait_limit_reports_its_reason() {
  assert_eq!(
    TerminationWaitError::WaitTimedOut.to_string(),
    "the actor system did not terminate within the wait limit"
  );
}

#[test]
fn wait_times_out_while_the_system_still_runs() {
  let mut system =
    ActorSystem::with_setup("TerminationWaitUnitSpec", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty());
  let future = system.when_terminated();

  assert_eq!(future.try_await_result(Duration::from_millis(10)), Err(TerminationWaitError::WaitTimedOut));
  assert!(!future.is_completed());

  let terminated = system.terminate_and_run().result().expect("terminate completes the future").expect("normal end");
  assert!(terminated.existence_confirmed());
  assert_eq!(future.try_await_result(Duration::from_millis(10)), Ok(Ok(terminated)));
}
