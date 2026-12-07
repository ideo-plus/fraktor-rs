//! The ticket of one waiter on a queue condition.

/// Names one waiter that [`QueueCondition::enroll`](crate::queue_condition::QueueCondition::enroll)
/// put among the waiters of a condition, until its wait returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConditionTicket(u64);

impl ConditionTicket {
  /// Returns the ticket that `value` names. A condition gives each waiter a
  /// value no other waiter of it holds at the same time.
  #[must_use]
  pub const fn new(value: u64) -> Self {
    Self(value)
  }

  /// Returns the value the condition gave this ticket.
  #[must_use]
  pub const fn value(self) -> u64 {
    self.0
  }
}
