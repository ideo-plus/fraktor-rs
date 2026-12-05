// SPDX-License-Identifier: Apache-2.0

use core::future::Future;
use core::time::Duration;

use crate::WakeSignal;

/// Lets a task wait on the same signal as callers of [`WakeSignal::wait`].
pub trait AsyncWakeSignal: WakeSignal {
  /// Waits for a notification or for `limit` to pass on the system clock.
  /// `None` waits without a timer. A notification sent before the wait must
  /// be available to it unless another waiter has consumed it.
  fn wait_async(&self, limit: Option<Duration>) -> impl Future<Output = ()> + Send;
}
