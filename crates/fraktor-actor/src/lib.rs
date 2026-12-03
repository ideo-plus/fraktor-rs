//! Actor core for fraktor-ng-rs.

#![cfg_attr(not(feature = "std"), no_std)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

#[cfg(feature = "std")]
pub mod adaptor;
pub mod kernel;

// syn-check: allow(module-wiring) -- library_extension! を展開した先から fraktor_actor 経由で linkme を参照するため（#277、オーナー承認 項目1797 e34765）
/// The link-time collection `library_extension!` expands to. Not part of
/// the API: a registering crate does not depend on linkme itself.
#[doc(hidden)]
pub use linkme;

/// The hooks a `no_std` build leaves unused.
///
/// The adaptor's record of the executors lent on a thread is a thread local
/// from the standard library, so a build without it has none. The kernel
/// reaches these hooks unconditionally; here they keep the same shape and do
/// nothing, which makes `Executor::lend_or_reuse` take `Executor::lend`'s
/// lock every time.
#[cfg(not(feature = "std"))]
mod adaptor {
  use crate::kernel::executor::Executor;

  /// Records one lend, which a `no_std` build never keeps.
  pub(crate) struct LentRegistration;

  impl LentRegistration {
    pub(crate) fn register(_mutex: &spin::Mutex<Executor>, _executor: &mut Executor) -> Self {
      Self
    }
  }

  /// Returns the executor lent under `mutex`, which a `no_std` build never records.
  pub(crate) fn active_lent_executor(_mutex: &spin::Mutex<Executor>) -> Option<*mut Executor> {
    None
  }
}
