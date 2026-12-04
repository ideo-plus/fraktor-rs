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
mod id_generation_error;
mod id_generator;
mod id_generator_policy;
mod lock_factory;
mod raw_lock;
mod run_outcome;
mod wake_signal;

pub use clock::Clock;
pub use dead_letter_trampoline::{DeadLetterJob, DeadLetterTrampoline};
pub use execution_host::{execution_host, ExecutionHost, PanicPayload};
pub use failure_catcher::FailureCatcher;
pub use id_generation_error::IdGenerationError;
pub use id_generator::IdGenerator;
pub use id_generator_policy::IdGeneratorPolicy;
pub use lock_factory::LockFactory;
pub use raw_lock::RawLock;
pub use run_outcome::RunOutcome;
pub use wake_signal::WakeSignal;
