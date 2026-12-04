//! The port for locks: the factory an adaptor passes, and the raw lock it makes
//! for each value the kernel guards.

mod lock_factory;
mod raw_lock;

pub use lock_factory::LockFactory;
pub use raw_lock::RawLock;
