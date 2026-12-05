//! The standard library's wake signals for callers that wait for a system.

use fraktor_actor_port::{WakeSignal, WakeSignalFactory};

use crate::dispatch::CondvarSignal;

#[cfg(test)]
#[path = "condvar_signal_factory_test.rs"]
mod tests;

/// A [`WakeSignalFactory`] that makes a [`CondvarSignal`] for each waiter.
///
/// Pekko has no counterpart; the port is temporary (stage 5c of #234,
/// #1224).
#[derive(Clone, Copy, Debug, Default)]
pub struct CondvarSignalFactory;

impl WakeSignalFactory for CondvarSignalFactory {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}
