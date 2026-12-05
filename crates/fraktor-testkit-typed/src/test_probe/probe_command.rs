//! What the actor of a test probe is asked to do.

use std::convert::Infallible;

use fraktor_actor_typed::actor_ref::ActorRef;

/// A message to the actor of a test probe.
///
/// Mirrors the messages of `TestProbeImpl.testActor`: Pekko casts its
/// private `WatchActor` and `Stop` into the probe's `ActorRef[M]`, and the
/// port names the three kinds in one type instead.
pub(crate) enum ProbeCommand<M> {
  /// A message for the test to receive.
  Message(M),
  /// Watch the actor, to queue its `Terminated`.
  Watch(ActorRef<Infallible>),
  /// Stop the probe's actor.
  Stop,
}
