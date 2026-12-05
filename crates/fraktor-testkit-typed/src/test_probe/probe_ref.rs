//! The reference a test probe hands out.

use fraktor_actor_kernel::kernel::{actor_path::ActorPath, actor_ref::ActorRef as ClassicActorRef};
use fraktor_actor_typed::actor_ref::{ActorRef, ActorRefImpl};

use crate::test_probe::probe_command::ProbeCommand;

/// The `ActorRef[M]` of a test probe: it sends each message to the probe's
/// actor as a [`ProbeCommand::Message`].
pub(crate) struct ProbeRef<M: 'static> {
  actor: ActorRef<ProbeCommand<M>>,
  classic: ClassicActorRef,
}

impl<M: Send + 'static> ProbeRef<M> {
  /// Wraps `actor`, the probe's actor in the kernel system.
  ///
  /// # Panics
  ///
  /// Panics when no kernel actor is behind `actor`.
  pub(crate) fn new(actor: ActorRef<ProbeCommand<M>>) -> Self {
    let classic = actor.classic_ref().expect("the actor of a test probe runs in a kernel system");
    Self { actor, classic }
  }
}

impl<M: Send + 'static> ActorRefImpl<M> for ProbeRef<M> {
  fn tell(&self, message: M) {
    self.actor.tell(ProbeCommand::Message(message));
  }

  fn path(&self) -> &ActorPath {
    self.actor.path()
  }

  fn uid(&self) -> i32 {
    self.classic.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    Some(self.classic.clone())
  }
}
