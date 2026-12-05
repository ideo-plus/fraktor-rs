//! Standard-library backed implementations.
//!
//! The implementations of the ports live in `fraktor-actor-adaptor-std`,
//! which knows nothing of the kernel; this module keeps their old paths and
//! holds the parts that need the kernel's types (#931 S6b, #946).

mod channel_boundary;
mod wait_driver;

pub use fraktor_actor_adaptor_std::dns::{SystemHostDnsConfiguration, UnsupportedHostDnsPlatformError};
pub use fraktor_actor_adaptor_std::id::{RandomIdGenerator, UnsupportedIdGeneratorPolicyError};
pub use fraktor_actor_adaptor_std::{
  CondvarSignal, RevolverSchedulerDriver, SenderThreadTrampoline, StdLockFactory, SystemClock, UnwindCatcher,
};

// The types the kernel crate defines keep their old paths here (#950,
// approved in e38169 and e38154). The adaptor exists only with `std`, which
// turns on the kernel's `blocking-api` that defines them.
pub use fraktor_actor_kernel::kernel::actor::ActorNotFound;
pub use fraktor_actor_kernel::kernel::actor::ResolveOneFuture;
pub use fraktor_actor_kernel::kernel::actor_system::TerminationWaitError;
pub use fraktor_actor_kernel::kernel::pattern::AskError;
pub use fraktor_actor_kernel::kernel::pattern::AskFuture;
pub use fraktor_actor_kernel::kernel::pattern::ErrorMessage;
pub use fraktor_actor_kernel::kernel::pattern::StatusAskError;
pub use fraktor_actor_kernel::kernel::pattern::StatusAskFuture;
pub use fraktor_actor_kernel::kernel::pattern::StatusReply;
pub use fraktor_actor_kernel::kernel::pattern::StatusReplyAck;

pub use channel_boundary::ChannelBoundary;
pub use wait_driver::attach_wait_driver;
