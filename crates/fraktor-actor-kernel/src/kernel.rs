//! Platform-independent actor path value semantics.

pub mod actor;
pub mod actor_path;
pub mod actor_ref;
pub mod address;
pub mod bytes;
pub mod collections;

mod execution_host;
#[cfg(not(target_has_atomic = "64"))]
mod id_allocator;

#[cfg(test)]
mod tests;

pub mod dispatch;
pub mod event;
pub mod executor;
pub mod extension;
pub mod io;
pub mod message;
pub mod pattern;
pub mod routing;
pub mod scheduler;
pub mod setup;
pub mod supervision;
pub mod sync;
pub mod text;
pub mod timing;
