//! The ports through which the actor kernel talks to its environment.
//!
//! Each port is a trait, with the small types its contract names. The kernel
//! calls them and never names an implementation; the adaptors implement them
//! and never name the kernel. This crate depends on neither, so the compiler
//! keeps both directions.

#![no_std]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

mod clock;
mod dead_letter_trampoline;
mod execution_host;
mod failure_catcher;
mod host_dns_configuration;
mod id_generation_error;
mod id_generator;
mod id_generator_policy;
mod lock_factory;
mod nameserver_address_error;
mod nameserver_address_parser;
mod raw_lock;
mod resolv_conf;
mod resolv_conf_parse_error;
mod resolv_conf_parser;
mod run_outcome;
mod scheduler_tick;
mod tick_outcome;
mod transport;
mod wake_signal;

pub use clock::Clock;
pub use dead_letter_trampoline::{DeadLetterJob, DeadLetterTrampoline};
pub use execution_host::{execution_host, ExecutionHost, PanicPayload};
pub use failure_catcher::FailureCatcher;
pub use host_dns_configuration::HostDnsConfiguration;
pub use id_generation_error::IdGenerationError;
pub use id_generator::IdGenerator;
pub use id_generator_policy::IdGeneratorPolicy;
pub use lock_factory::LockFactory;
pub use nameserver_address_error::NameserverAddressError;
pub use nameserver_address_parser::parse_nameserver_address;
pub use raw_lock::RawLock;
pub use resolv_conf::ResolvConf;
pub use resolv_conf_parse_error::ResolvConfParseError;
pub use resolv_conf_parser::ResolvConfParser;
pub use run_outcome::RunOutcome;
pub use scheduler_tick::SchedulerTick;
pub use tick_outcome::TickOutcome;
pub use transport::Transport;
pub use wake_signal::WakeSignal;
