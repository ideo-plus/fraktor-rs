//! Standard-library backed implementations.

mod actor_not_found;
mod ask_driver;
mod ask_error;
mod ask_future;
mod channel_boundary;
mod condvar_signal;
mod error_message;
mod random_id_generator;
mod resolve_one_future;
mod revolver_scheduler_driver;
mod sender_thread_trampoline;
mod status_ask_error;
mod status_ask_future;
mod status_reply;
mod status_reply_ack;
// The unit tests of this crate link the kernel's test host instead: a binary
// links exactly one (#931 S5, design §2.8). This goes when the adaptor moves to
// its own crate (S6b).
#[cfg(not(test))]
mod std_execution_host;
mod std_lock_factory;
mod system_clock;
mod system_host_dns_configuration;
mod termination_wait_error;
mod unsupported_host_dns_platform_error;
mod unsupported_id_generator_policy_error;
mod unwind_catcher;
mod windows_adapter;
mod windows_ip_helper;

pub use actor_not_found::ActorNotFound;
pub use ask_driver::attach_wait_driver;
pub use ask_error::AskError;
pub use ask_future::AskFuture;
pub use channel_boundary::ChannelBoundary;
pub use condvar_signal::CondvarSignal;
pub use error_message::ErrorMessage;
pub use random_id_generator::RandomIdGenerator;
pub use resolve_one_future::ResolveOneFuture;
pub use revolver_scheduler_driver::RevolverSchedulerDriver;
pub use sender_thread_trampoline::SenderThreadTrampoline;
pub use status_ask_error::StatusAskError;
pub use status_ask_future::StatusAskFuture;
pub use status_reply::StatusReply;
pub use status_reply_ack::StatusReplyAck;
pub use std_lock_factory::StdLockFactory;
pub use system_clock::SystemClock;
pub use system_host_dns_configuration::SystemHostDnsConfiguration;
pub use termination_wait_error::TerminationWaitError;
pub use unsupported_host_dns_platform_error::UnsupportedHostDnsPlatformError;
pub use unsupported_id_generator_policy_error::UnsupportedIdGeneratorPolicyError;
pub use unwind_catcher::UnwindCatcher;
