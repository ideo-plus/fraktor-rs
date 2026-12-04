//! The port through which a driver advances the scheduler by a tick, and what
//! a tick reports.

mod scheduler_tick;
mod tick_outcome;

pub use scheduler_tick::SchedulerTick;
pub use tick_outcome::TickOutcome;
