//! The multiplier for scaled test-kit timeouts.

use core::time::Duration;

// Stands in for the `pekko.test.timefactor` that a Pekko build raises through
// a system property on a slow machine.
const TEST_TIME_FACTOR_ENV: &str = "FRAKTOR_TEST_TIME_FACTOR";

/// A finite, positive multiplier for test-kit durations.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TestTimeFactor(f64);

impl TestTimeFactor {
  /// Creates a test time factor.
  ///
  /// # Panics
  ///
  /// Panics when `factor` is not finite and strictly positive.
  #[must_use]
  pub fn new(factor: f64) -> Self {
    assert!(factor.is_finite() && factor > 0.0, "the time factor must be a finite positive number, was {factor}");
    Self(factor)
  }

  /// Returns the factor that `FRAKTOR_TEST_TIME_FACTOR` names, or 1.0 when it
  /// is unset or is not a finite positive number.
  #[must_use]
  pub fn from_env() -> Self {
    Self::from_env_value(std::env::var(TEST_TIME_FACTOR_ENV).ok().as_deref())
  }

  pub(crate) fn from_env_value(value: Option<&str>) -> Self {
    value
      .and_then(|text| text.trim().parse::<f64>().ok())
      .filter(|factor| factor.is_finite() && *factor > 0.0)
      .map_or_else(Self::default, Self)
  }

  pub(super) fn value(self) -> f64 {
    self.0
  }

  pub(super) fn dilate(self, duration: Duration) -> Duration {
    duration.mul_f64(self.0)
  }
}

impl Default for TestTimeFactor {
  fn default() -> Self {
    Self(1.0)
  }
}
