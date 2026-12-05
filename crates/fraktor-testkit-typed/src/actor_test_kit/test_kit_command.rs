//! What the guardian of a test kit is asked to do.

use std::fmt;

use fraktor_actor_typed::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};

/// A message to the guardian of an [`ActorTestKit`](crate::actor_test_kit::ActorTestKit).
///
/// Mirrors `ActorTestKitGuardian.TestKitCommand`. Pekko's commands
/// (`SpawnActor`, `SpawnActorAnonymous`, `StopActor`, `ActorStopped`) each
/// carry a typed behavior or reference of their own type; a command here
/// carries the work itself, which the guardian runs in its context, and
/// answers through what the work captured.
pub struct TestKitCommand {
  work: Box<dyn FnOnce(&mut dyn ActorContext<TestKitCommand>) + Send>,
}

impl TestKitCommand {
  /// Creates the command that runs `work` in the guardian's context.
  pub(crate) fn new(work: impl FnOnce(&mut dyn ActorContext<TestKitCommand>) + Send + 'static) -> Self {
    Self { work: Box::new(work) }
  }

  /// Returns the behavior of the test kit's guardian.
  ///
  /// Mirrors `ActorTestKitGuardian.testKitGuardian`.
  pub(crate) fn guardian() -> Behavior<TestKitCommand> {
    Behaviors::receive(|context, command: TestKitCommand| {
      (command.work)(context);
      Behaviors::same()
    })
  }
}

impl fmt::Debug for TestKitCommand {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("TestKitCommand")
  }
}
