//! Platform-independent actor path value semantics.

pub mod actor;
pub mod actor_path;
pub mod actor_ref;
pub mod actor_system;
pub mod address;
pub mod broadcast;

mod execution_host;
#[cfg(any(test, not(target_has_atomic = "64")))]
mod id_allocator;

#[cfg(not(target_has_atomic = "64"))]
pub(crate) use id_allocator::IdAllocator;

#[cfg(test)]
mod tests;

pub use fraktor_actor_port::Clock;

// syn-check: allow(module-wiring) -- 旧公開パス kernel::<module> を同じ型のまま保つため、末端でない util からの再エクスポートをこの 1 文に限る
#[doc(inline)]
pub use util::{
  byte_iterator, byte_string, double_linked_list, frequency_list, frequency_sketch, immutable_int_map, message_buffer,
  pretty_duration, recency_list, segmented_recency_list,
};

pub mod dispatch;
pub mod event;
pub mod executor;
pub mod extension;
pub mod glob;
pub mod index;
pub mod io;
pub mod message;
pub mod pattern;
pub mod routing;
pub mod scheduler;
pub mod setup;
pub mod supervision;
pub mod switch;
pub mod sync;
pub mod timeout;
pub mod token_bucket;
// syn-check: allow(ambiguous-suffix) -- Pekko の util 名前空間に合わせた公開モジュール名
pub mod util;
pub mod version;
pub mod wildcard_index;
