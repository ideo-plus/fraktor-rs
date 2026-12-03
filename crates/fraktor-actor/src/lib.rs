//! Actor core for fraktor-ng-rs.

#![cfg_attr(not(feature = "std"), no_std)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

#[cfg(feature = "std")]
pub mod adaptor;
pub mod kernel;

// syn-check: allow(module-wiring) -- library_extension! を展開した先から fraktor_actor 経由で linkme を参照するため（#277、オーナー承認 2026-12-04、e34765）
/// The link-time collection `library_extension!` expands to. Not part of
/// the API: a registering crate does not depend on linkme itself.
#[doc(hidden)]
pub use linkme;

/// The hooks of the execution permit in a `no_std` build.
///
/// The adaptor's record of the execution permits a thread holds is a
/// thread local from the standard library, so a build without it has none.
/// The kernel reaches these hooks unconditionally; here they keep the same
/// shape and record nothing. Instead, a `no_std` build tells execution
/// contexts apart by the one the boundary names
/// (`ShardBoundary::reentry_context_id`): a call back into the system from
/// `receive` reuses the permit when the boundary names the context that
/// holds it, and is refused when the boundary names none (#689).
#[cfg(not(feature = "std"))]
mod adaptor {
  use crate::kernel::executor::GatedExecutor;

  /// Records one permit, which a `no_std` build never keeps.
  pub(crate) struct HeldPermit;

  impl HeldPermit {
    pub(crate) fn register(_gate: &GatedExecutor) -> Self {
      Self
    }
  }

  /// Returns whether this thread holds the permit of `gate`, which a
  /// `no_std` build never records.
  pub(crate) fn holds_permit(_gate: &GatedExecutor) -> bool {
    false
  }

  /// Runs `body` without catching panics, which unwind or abort as the
  /// target decides.
  pub(crate) fn catch_unwind<R>(body: impl FnOnce() -> R) -> Result<R, alloc::boxed::Box<dyn core::any::Any + Send>> {
    Ok(body())
  }

  /// Runs cleanup without catching panics.
  pub(crate) fn ignore_unwind(body: impl FnOnce()) {
    body();
  }

  /// Runs a call into a system. A `no_std` build cannot catch a panic, so
  /// `settle` never runs.
  pub(crate) fn settle_unwind<R>(body: impl FnOnce() -> R, _settle: impl FnOnce()) -> R {
    body()
  }

  /// Raises a panic for the value a catcher kept. A `no_std` build cannot
  /// raise the value itself, so it raises a panic that names where it came
  /// from.
  pub(crate) fn resume_panic(_payload: alloc::boxed::Box<dyn core::any::Any + Send>) -> ! {
    panic!("a termination callback panicked")
  }

  /// Returns the execution context `declare` reads from the boundary,
  /// which is how a `no_std` build tells contexts apart.
  pub(crate) fn declared_context(declare: impl FnOnce() -> Option<usize>) -> Option<usize> {
    declare()
  }
}
