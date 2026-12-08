//! Platform-independent actor path value semantics.

pub mod actor;
pub mod actor_path;
pub mod actor_ref;
pub mod address;
pub mod bounded_blocking_queue;
pub mod bytes;

mod execution_host;
#[cfg(not(target_has_atomic = "64"))]
mod id_allocator;

#[cfg(test)]
mod tests;

pub mod dispatch;
pub mod double_linked_list;
pub mod event;
pub mod executor;
pub mod extension;
pub mod frequency_list;
pub mod frequency_sketch;
pub mod immutable_int_map;
pub mod index;
pub mod io;
pub mod message;
pub mod message_buffer;
pub mod pattern;
pub mod recency_list;
pub mod routing;
pub mod scheduler;
pub mod segmented_recency_list;
pub mod setup;
pub mod supervision;
pub mod sync;
pub mod text;
pub mod timing;
pub mod wildcard_index;
