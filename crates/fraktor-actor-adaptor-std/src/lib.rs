//! The standard library's implementations of the ports of the actor kernel.
//!
//! Each type here implements a port of `fraktor-actor-port`: waiting and
//! waking, clocks, locks, catching a panic, carrying values, the host the
//! process runs on, the timer of real-time deadlines, and the threads that run
//! the mailboxes of a dispatcher. This crate depends on the port alone and knows nothing of
//! the kernel; the crate that assembles the actor system (`fraktor-actor`)
//! wires them in (#931 S6b, #946).

#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

mod boundary;
mod condvar_queue_condition;
mod condvar_queue_condition_factory;
mod condvar_signal_factory;
mod dead_letter;
mod deadline;
mod dispatch;
pub mod dns;
mod fork_join_executor;
mod fork_join_executor_factory;
mod host;
pub mod id;
mod process_user;
mod scheduler;
mod std_thread_factory;
mod supervision;
mod sync;
#[cfg(test)]
mod tests;
mod thread_pool_config;
mod thread_pool_executor;
mod thread_pool_executor_factory;
mod time;

pub use boundary::ChannelBoundary;
pub use condvar_queue_condition::CondvarQueueCondition;
pub use condvar_queue_condition_factory::CondvarQueueConditionFactory;
pub use condvar_signal_factory::CondvarSignalFactory;
pub use dead_letter::SenderThreadTrampoline;
pub use dispatch::CondvarSignal;
pub use fork_join_executor_factory::ForkJoinExecutorFactory;
pub use host::StdExecutionHost;
pub use process_user::user_name;
pub use scheduler::RevolverSchedulerDriver;
pub use std_thread_factory::StdThreadFactory;
pub use supervision::UnwindCatcher;
pub use sync::StdLockFactory;
pub use thread_pool_config::scaled_pool_size;
pub use thread_pool_executor::ThreadPoolExecutor;
pub use thread_pool_executor_factory::ThreadPoolExecutorFactory;
pub use time::SystemClock;
