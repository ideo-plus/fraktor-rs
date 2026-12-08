// SPDX-License-Identifier: Apache-2.0

use core::{
  sync::atomic::{AtomicBool, Ordering},
  time::Duration,
};

use fraktor_actor_port::WakeSignal;

/// Non-blocking wake signal for cooperative `no_std` polling loops.
pub struct NoStdWakeSignal {
  raised: AtomicBool,
}

impl NoStdWakeSignal {
  /// Creates a lowered wake signal.
  #[must_use]
  pub const fn new() -> Self {
    Self { raised: AtomicBool::new(false) }
  }
}

impl Default for NoStdWakeSignal {
  fn default() -> Self {
    Self::new()
  }
}

impl WakeSignal for NoStdWakeSignal {
  fn notify(&self) {
    self.raised.store(true, Ordering::Release);
  }

  fn wait(&self, _max: Duration) -> bool {
    self.raised.swap(false, Ordering::AcqRel)
  }
}
