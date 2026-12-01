//! The period in which a supervisor counts restart requests.

use core::time::Duration;

#[cfg(test)]
#[path = "restart_window_test.rs"]
mod tests;

/// The largest finite window Pekko accepts, in milliseconds (`i32::MAX`).
const PEKKO_MAX_WINDOW_MILLIS: u64 = i32::MAX as u64;

/// Specifies how a supervisor measures its restart allowance.
#[derive(Clone, Copy, Debug)]
pub enum RestartWindow {
  /// Count all restart requests made over the child's lifetime.
  Unbounded,
  /// Start a new count once this duration has passed since the window opened.
  ///
  /// A finite window is measured in whole milliseconds and capped at
  /// 2_147_483_647 ms (`i32::MAX`), as Pekko's `withinTimeRange` is.
  Within(Duration),
}

impl RestartWindow {
  /// Returns the duration of a finite window.
  ///
  /// The duration is truncated to whole milliseconds and capped at
  /// 2_147_483_647 ms (`i32::MAX`), so a window shorter than one millisecond
  /// becomes zero and a longer one becomes the cap. This mirrors Pekko's
  /// `withinTimeRange`, which keeps the smaller of `Int.MaxValue` and the
  /// window in milliseconds.
  pub(crate) fn duration(self) -> Option<Duration> {
    match self {
      | Self::Unbounded => None,
      | Self::Within(duration) => {
        let millis = u64::try_from(duration.as_millis().min(u128::from(PEKKO_MAX_WINDOW_MILLIS)))
          .unwrap_or(PEKKO_MAX_WINDOW_MILLIS);
        Some(Duration::from_millis(millis))
      },
    }
  }
}
