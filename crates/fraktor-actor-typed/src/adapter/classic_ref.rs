//! A typed reference to an actor of the kernel.

use core::marker::PhantomData;

use fraktor_actor_kernel::kernel::{actor_path::ActorPath, actor_ref::ActorRef as ClassicActorRef};

use crate::{actor_ref::ActorRefImpl, adapter::CarriedMessage};

/// The typed reference to an actor that runs in a kernel system.
///
/// Mirrors `ActorRefAdapter`. A message is sent in a [`CarriedMessage`]
/// without a sender, which the kernel spells as its dead letters, as a typed
/// `tell` sends with `Actor.noSender`.
pub(crate) struct ClassicRef<T> {
  target: ClassicActorRef,
  no_sender: ClassicActorRef,
  path: ActorPath,
  _message: PhantomData<fn(T)>,
}

impl<T> ClassicRef<T> {
  /// Wraps `target`, sending without a sender through `no_sender`.
  pub(crate) fn new(target: ClassicActorRef, no_sender: ClassicActorRef) -> Self {
    let path = target.path();
    Self { target, no_sender, path, _message: PhantomData }
  }
}

impl<T: Send + 'static> ActorRefImpl<T> for ClassicRef<T> {
  fn tell(&self, message: T) {
    self.target.tell(CarriedMessage::new(message), self.no_sender.clone());
  }

  fn path(&self) -> &ActorPath {
    &self.path
  }

  fn uid(&self) -> i32 {
    self.target.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    Some(self.target.clone())
  }
}
