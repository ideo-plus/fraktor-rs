//! The port that makes a wake signal for each caller waiting for a system.

use alloc::boxed::Box;

use crate::dispatch::WakeSignal;

/// Makes a new [`WakeSignal`] for each caller that waits for the execution
/// permit of a system whose mailboxes run on a pool.
///
/// Pekko has no counterpart: it runs the actors of a system on many threads
/// at once and has no permit to wait for. Stage 5a of #234 (#256) keeps one
/// permit per system and lets another thread wait for it instead of
/// refusing it; the kernel cannot block a thread, so it asks the adaptor for
/// a signal to sleep on and hands the permit to the waiter that came first.
/// This port is temporary: stage 5c (#1224) removes the permit, and this
/// port with it.
pub trait WakeSignalFactory: Send + Sync {
  /// Returns a new signal, not raised and not shared with any other.
  fn new_signal(&self) -> Box<dyn WakeSignal>;
}
