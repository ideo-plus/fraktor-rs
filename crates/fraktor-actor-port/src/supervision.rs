//! The port for catching the failure of a run, and the outcome it reports.

mod failure_catcher;
mod run_outcome;

pub use failure_catcher::FailureCatcher;
pub use run_outcome::RunOutcome;
