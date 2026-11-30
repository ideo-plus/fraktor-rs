//! Platform-independent actor path value semantics.

pub mod actor;
pub mod actor_path;
pub mod actor_ref;
pub mod actor_system;
pub mod address;
pub mod broadcast;
pub mod byte_iterator;
pub mod byte_string;

mod clock;

#[cfg(any(test, not(target_has_atomic = "64")))]
mod id_allocator;

#[cfg(not(target_has_atomic = "64"))]
pub(crate) use id_allocator::IdAllocator;

#[cfg(test)]
mod tests;

pub use clock::Clock;

pub mod dispatch;
pub mod double_linked_list;
pub mod event;
pub mod executor;
pub mod extension;
pub mod frequency_list;
pub mod frequency_sketch;
pub mod glob;
pub mod immutable_int_map;
pub mod index;
pub mod io;
pub mod message;
pub mod message_buffer;
pub mod pretty_duration;
pub mod recency_list;
pub mod segmented_recency_list;
pub mod setup;
pub mod supervision;
pub mod switch;
pub mod sync;
pub mod timeout;
pub mod token_bucket;
pub mod version;
pub mod wildcard_index;
