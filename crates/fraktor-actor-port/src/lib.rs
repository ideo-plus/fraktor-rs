//! The ports through which the actor kernel talks to its environment.
//!
//! Each port is a trait, with the small types its contract names. The kernel
//! calls them and never names an implementation; the adaptors implement them
//! and never name the kernel. This crate depends on neither, so the compiler
//! keeps both directions.

#![no_std]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

mod async_wake_signal;
mod boundary;
mod condition_ticket;
mod dead_letter;
mod deadline;
mod dispatch;
mod dispatcher_executor;
mod dispatcher_executor_config;
mod dispatcher_executor_factory;
pub mod dns;
mod fork_join_executor_config;
mod host;
pub mod id;
mod parallelism_factor;
mod queue_condition;
mod queue_condition_factory;
mod rejected_execution;
pub mod scheduler;
pub mod supervision;
pub mod sync;
mod task_spawner;
mod thread_factory;
mod thread_pool_executor_config;
mod time;
mod wake_signal_factory;

pub use async_wake_signal::AsyncWakeSignal;
pub use boundary::Transport;
pub use condition_ticket::ConditionTicket;
pub use dead_letter::{DeadLetterJob, DeadLetterTrampoline};
pub use deadline::{deadline_timer, DeadlineDecision, DeadlineJob, DeadlineTimer};
pub use dispatch::WakeSignal;
pub use dispatcher_executor::DispatcherExecutor;
pub use dispatcher_executor_config::DispatcherExecutorConfig;
pub use dispatcher_executor_factory::DispatcherExecutorFactory;
pub use fork_join_executor_config::ForkJoinExecutorConfig;
pub use host::{execution_host, ExecutionHost, PanicPayload};
pub use parallelism_factor::ParallelismFactor;
pub use queue_condition::QueueCondition;
pub use queue_condition_factory::QueueConditionFactory;
pub use rejected_execution::RejectedExecution;
pub use task_spawner::TaskSpawner;
pub use thread_factory::ThreadFactory;
pub use thread_pool_executor_config::ThreadPoolExecutorConfig;
pub use time::Clock;
pub use wake_signal_factory::WakeSignalFactory;
