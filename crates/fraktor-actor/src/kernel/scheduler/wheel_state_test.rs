//! Test-side reads of [`WheelState`](super::WheelState).

use super::WheelState;

impl WheelState {
  /// Returns the number of wheel buckets, which no behaviour of the
  /// scheduler shows.
  pub(crate) fn wheel_size(&self) -> usize {
    self.wheel.len()
  }
}
