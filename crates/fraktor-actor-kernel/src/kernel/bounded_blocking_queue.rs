//! A queue of limited capacity whose callers wait for room and for
//! elements, Pekko's `org.apache.pekko.util.BoundedBlockingQueue`.

mod backing_queue;
mod blocking_queue;
mod drain_target;
mod snapshot_iterator;

pub use backing_queue::BackingQueue;
pub use blocking_queue::BoundedBlockingQueue;
pub use drain_target::DrainTarget;
pub use snapshot_iterator::BoundedBlockingQueueIterator;
