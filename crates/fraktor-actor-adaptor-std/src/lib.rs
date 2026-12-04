//! The standard library's implementations of the ports of the actor kernel.
//!
//! Each type here implements a port of `fraktor-actor-port`: waiting and
//! waking, clocks, locks, catching a panic, carrying values, and the host the
//! process runs on. This crate depends on the port alone and knows nothing of
//! the kernel; the crate that assembles the actor system (`fraktor-actor`)
//! wires them in (#931 S6b, #946).

#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

mod channel_boundary;
mod condvar_signal;
mod random_id_generator;
mod revolver_scheduler_driver;
mod sender_thread_trampoline;
mod std_execution_host;
mod std_lock_factory;
mod system_clock;
mod system_host_dns_configuration;
mod unsupported_host_dns_platform_error;
mod unsupported_id_generator_policy_error;
mod unwind_catcher;
mod windows_adapter;
mod windows_ip_helper;

pub use channel_boundary::ChannelBoundary;
pub use condvar_signal::CondvarSignal;
pub use random_id_generator::RandomIdGenerator;
pub use revolver_scheduler_driver::RevolverSchedulerDriver;
pub use sender_thread_trampoline::SenderThreadTrampoline;
pub use std_execution_host::StdExecutionHost;
pub use std_lock_factory::StdLockFactory;
pub use system_clock::SystemClock;
pub use system_host_dns_configuration::SystemHostDnsConfiguration;
pub use unsupported_host_dns_platform_error::UnsupportedHostDnsPlatformError;
pub use unsupported_id_generator_policy_error::UnsupportedIdGeneratorPolicyError;
pub use unwind_catcher::UnwindCatcher;
