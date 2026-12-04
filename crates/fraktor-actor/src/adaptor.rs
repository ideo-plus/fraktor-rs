//! Standard-library backed implementations.
//!
//! The implementations of the ports live in `fraktor-actor-adaptor-std`,
//! which knows nothing of the kernel; this module keeps their old paths and
//! holds the parts that need the kernel's types (#931 S6b, #946).

mod actor_not_found;
mod ask_error;
mod ask_future;
mod ask_timer;
mod channel_boundary;
mod error_message;
mod resolve_one_future;
mod status_ask_error;
mod status_ask_future;
mod status_reply;
mod status_reply_ack;
mod wait_driver;

pub use fraktor_actor_adaptor_std::dns::{SystemHostDnsConfiguration, UnsupportedHostDnsPlatformError};
pub use fraktor_actor_adaptor_std::id::{RandomIdGenerator, UnsupportedIdGeneratorPolicyError};
pub use fraktor_actor_adaptor_std::{
  CondvarSignal, RevolverSchedulerDriver, SenderThreadTrampoline, StdLockFactory, SystemClock, UnwindCatcher,
};

pub use fraktor_actor_kernel::kernel::actor_system::TerminationWaitError;

pub use actor_not_found::ActorNotFound;
pub use ask_error::AskError;
pub use ask_future::AskFuture;
pub use channel_boundary::ChannelBoundary;
pub use error_message::ErrorMessage;
pub use resolve_one_future::ResolveOneFuture;
pub use status_ask_error::StatusAskError;
pub use status_ask_future::StatusAskFuture;
pub use status_reply::StatusReply;
pub use status_reply_ack::StatusReplyAck;
pub use wait_driver::attach_wait_driver;
