//! The layer that runs typed behaviors as actors of the kernel.
//!
//! Mirrors Pekko's `org.apache.pekko.actor.typed.internal.adapter`: a typed
//! actor is a kernel actor that interprets its behavior, its context wraps
//! the kernel's context, and its reference wraps the kernel's reference.

mod actor_adapter;
mod actor_context_adapter;
mod carried_message;
mod classic_ref;
mod erased_classic_ref;

pub(crate) use actor_adapter::ActorAdapter;
pub(crate) use actor_context_adapter::ActorContextAdapter;
pub(crate) use carried_message::CarriedMessage;
pub(crate) use classic_ref::ClassicRef;
pub(crate) use erased_classic_ref::ErasedClassicRef;
