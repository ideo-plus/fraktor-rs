//! Actor core for fraktor-ng-rs.

#![cfg_attr(not(feature = "std"), no_std)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

#[cfg(feature = "std")]
pub mod adaptor;
pub mod kernel;

/// The hooks a `no_std` build leaves unused.
///
/// The adaptor's record of the execution permits a thread holds is a
/// thread local from the standard library, so a build without it has none.
/// The kernel reaches these hooks unconditionally; here they keep the same
/// shape and record nothing, which makes `Executor::lend` take the permit
/// every time, so a call back into the system from `receive` is still
/// refused (#689).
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

  /// Raises a panic for the value a catcher kept. A `no_std` build cannot
  /// raise the value itself, so it raises a panic that names where it came
  /// from.
  pub(crate) fn resume_panic(_payload: alloc::boxed::Box<dyn core::any::Any + Send>) -> ! {
    panic!("a termination callback panicked")
  }
}
