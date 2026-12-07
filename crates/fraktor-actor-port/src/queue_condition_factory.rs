//! The port that makes the wait conditions of a bounded blocking queue.

use alloc::boxed::Box;

use crate::queue_condition::QueueCondition;

/// Makes the wait conditions of a queue, Pekko's `lock.newCondition()` in
/// `BoundedBlockingQueue.createNotEmptyCondition` and
/// `createNotFullCondition`.
pub trait QueueConditionFactory: Send + Sync {
  /// Returns a new condition that no waiter has enrolled with.
  fn new_condition(&self) -> Box<dyn QueueCondition>;
}
