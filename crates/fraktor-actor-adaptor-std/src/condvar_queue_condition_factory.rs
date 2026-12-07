//! The factory of queue conditions that sleep on standard condition
//! variables.

use fraktor_actor_port::{QueueCondition, QueueConditionFactory};

use crate::condvar_queue_condition::CondvarQueueCondition;

/// Makes a [`CondvarQueueCondition`] for each condition of a queue.
#[derive(Clone, Copy, Debug, Default)]
pub struct CondvarQueueConditionFactory;

impl QueueConditionFactory for CondvarQueueConditionFactory {
  fn new_condition(&self) -> Box<dyn QueueCondition> {
    Box::new(CondvarQueueCondition::new())
  }
}
